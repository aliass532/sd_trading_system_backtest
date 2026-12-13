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
resolved, so aliases/from-imports are not a way around it (R3), and the
process surface is enumerated by mechanism (R4, same registry as the
core gate): subprocess/multiprocessing/pty/ctypes, the os
exec/spawn/posix_spawn/fork families, asyncio subprocess entry points
and the concurrent.futures process pool, as references, assignment
aliases and literal lookups alike.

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
_DANGEROUS = {"os.system", "os.startfile",
              "asyncio.create_subprocess_exec",
              "asyncio.create_subprocess_shell",
              "concurrent.futures.ProcessPoolExecutor"}
_PROCESS_MODULES = ("subprocess", "multiprocessing", "pty", "ctypes",
                    "asyncio.subprocess", "concurrent.futures.process",
                    "_posixsubprocess", "_winapi", "_ctypes",
                    "_multiprocessing", "_subprocess")  # R5, as the core
_PROCESS_FAMILIES = ("os.exec", "os.spawn", "os.posix_spawn", "os.fork",
                     "os.popen")   # execv/execlpe/spawnvp/forkpty/popen2...
_PROCESS_LEAVES = {"create_subprocess_exec", "create_subprocess_shell",
                   "subprocess_exec", "subprocess_shell",
                   "ProcessPoolExecutor", "forkpty", "posix_spawn",
                   "posix_spawnp", "startfile"} | {
    f"{family}{suffix}" for family in ("exec", "spawn")
    for suffix in ("l", "le", "lp", "lpe", "v", "ve", "vp", "vpe")}
_LOOKUP_LEAVES = _PROCESS_LEAVES | _BANNED_CALLS | {
    "system", "popen", "fork", "spawn", "import_module", "exec_module",
    "load_module", "__import__"}
_PROSE_LEAVES = {"testing", "replay", "simulation"}
_OLD_LEAVES = {name.rsplit(".", 1)[-1] for name in _BANNED_PREFIXES} | _PROSE_LEAVES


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



def _dangerous(resolved: str) -> bool:
    resolved = _canonical(resolved)
    return resolved in _DANGEROUS \
        or any(resolved == m or resolved.startswith(m + ".")
               for m in _PROCESS_MODULES) \
        or resolved.startswith(_PROCESS_FAMILIES)


# R5/R6/R7: one typed-value resolver, not a list of spellings a probe used.
# R5 resolved an inline lookup but a binding saved only a module chain, so
# storing the intermediate (``d = os.__dict__``, ``g = os.__dict__.get``,
# ``f = attrgetter('stats')``, ``e = eval``) walked through both gates.
# A value therefore carries its KIND, and the kind propagates through
# every ordinary binding form to a fixpoint.  R6 still enumerated binding
# forms per scope (a class body knew only a direct single-name assignment,
# a ``match`` sequence knew no star), left ``operator.getitem`` out of the
# lookup kind, and judged a lookup chain by less than the dotted chain.
# R7 therefore has ONE scope-aware binding collector (module, function
# and class bodies collect the same forms; a class body also mirrors each
# bare name it binds into the attribute namespace, except names declared
# ``global``/``nonlocal`` there, and nested function/lambda/comprehension
# scopes are not class attributes -- their defaults, decorators, bases
# and annotations still belong to the containing scope), ONE sequence
# aligner for tuple unpacking and ``match`` sequences (star included;
# the star/rest capture itself is a container), and one lookup kind.
# The matrix this covers:
#
# * kinds: chain (module/object/dangerous leaf), namespace mapping
#   (whose ``__dict__``/``vars()``/``globals()``/``locals()``/
#   ``sys.modules``/``__builtins__`` it is, copies included), bound
#   mapping method, bound ``__getattribute__``, unbound lookup function
#   (``getattr``/``vars``/``object.__getattribute__``/``dict.get`` and
#   its mapping-type twins/``operator.getitem``/``operator.call``,
#   ``__call__`` of any of these), getter factory, stored getter object
#   (``attrgetter``/``itemgetter``/``methodcaller`` with its literal
#   names), banned-builtin seed (``eval``/``exec``/``compile``/
#   ``__import__``), namespace writer (``setattr``/``setitem``/bound
#   ``update``, stored or inline);
# * binding forms, in every scope above: assignment (chained/tuple with
#   star/annotated/augmented), walrus, parameter defaults, conditional/
#   boolean branches, rebinding and ``del`` (every origin kept,
#   conservatively), ``match`` capture (as/or/sequence with star/
#   mapping/class keyword), imports, class attribute, instance attribute
#   (``self.x``/``c.x``/``setattr`` literal/namespace subscript and
#   namespace ``update``/``setdefault``/``setitem`` writes -- judged
#   conservatively by attribute name, so an unrelated receiver with the
#   same attribute may be red; the new chain has no such collision), a
#   literal-sequence/set/dict-key loop or comprehension (``enumerate``/
#   ``zip`` of literals included), ``with nullcontext``/``closing``;
# * uses: attribute, subscript, mapping/lookup call, stored getter
#   applied (its receiver judged), banned builtin called.  A lookup
#   chain is judged by the same criterion as the dotted chain in each
#   gate, and a call by its resolved chain, not only its spelling.
#
# A computed, concatenated or decoded name, a container element (star/
# rest captures, mapping values, an ordinary dict's entries), a call
# result that is not a literal lookup (``copy.copy``, a wrapper or
# ``functools.partial``, an exception or ordinary ``with`` value, a
# positional class pattern whose ``__match_args__`` is not in this file),
# and a caller-handed callable return nothing and stay the stated static
# limit; an ordinary mapping (``d.get('window')``), ``record.system``
# and ``scipy.__version__`` stay legal.  ``posix`` and ``nt`` are ``os``
# under its platform names and canonicalise before any judgement.  This
# block is identical in the core and backtest gates, and BT0-06 reuses
# the core copy: one semantics, never three.
_OS_ALIASES = {"posix": "os", "nt": "os"}
_MAP_METHODS = ("get", "pop", "setdefault", "__getitem__", "copy",
                "update", "__setitem__")
_MAP_TYPES = ("dict", "MappingProxyType", "Mapping", "MutableMapping")
_FACTORIES = ("attrgetter", "itemgetter", "methodcaller")
_BANNED_BUILTINS = ("eval", "exec", "compile", "__import__")
_LOOKUP_BUILTINS = ("getattr", "vars", "globals", "locals")


def _canonical(name: str) -> str:
    head, dot, rest = name.partition(".")
    return _OS_ALIASES.get(head, head) + dot + rest


def _literal(expr):
    return expr.value if isinstance(expr, ast.Constant) \
        and isinstance(expr.value, str) else None


def _leaf(node) -> str:
    while isinstance(node, ast.NamedExpr):
        node = node.value
    return node.attr if isinstance(node, ast.Attribute) else \
        node.id if isinstance(node, ast.Name) else ""


def _classify(chain: str) -> tuple:
    """The typed value one resolved dotted chain denotes (R6/R7)."""
    c = _canonical(chain)
    receiver, _, leaf = c.rpartition(".")
    if leaf == "__call__" and receiver:
        return _classify(receiver)      # g.__call__(...) is g(...)
    if c in ("sys.modules", "__builtins__"):
        return ("mapping", "", c)
    if leaf == "__dict__" and receiver:
        return ("mapping", receiver, c)
    if leaf in _MAP_METHODS and receiver:
        space = _classify(receiver)
        if space[0] == "mapping":
            return ("mapmethod", leaf, space[1], c)
        if receiver.rsplit(".", 1)[-1] in _MAP_TYPES:
            return ("lookup", f"dict.{leaf}", c)   # unbound, any twin
    if leaf in ("__getattribute__", "__getattr__") and receiver:
        if receiver.rsplit(".", 1)[-1] in ("object", "type", "ModuleType") \
                or receiver.endswith(".__class__"):
            return ("lookup", f"object.{leaf}", c)
        return ("attrmethod", receiver, c)
    if leaf in _FACTORIES:
        return ("factory", leaf, c)
    if leaf == "getitem" or c == "operator.call":
        return ("lookup", f"operator.{leaf}", c)
    if leaf == "setitem" or (leaf == "setattr"
                             and receiver in ("", "builtins")):
        return ("writer", leaf, c)
    if leaf == "__setattr__" and receiver:
        return ("writer", "setattr" if receiver.rsplit(".", 1)[-1] == "object"
                else "bound_setattr", c)
    if leaf in _LOOKUP_BUILTINS and receiver in ("", "builtins"):
        return ("lookup", leaf, c)
    if leaf in _BANNED_BUILTINS and receiver in ("", "builtins"):
        return ("builtin", leaf, c)
    return ("chain", c)


def _values(node, bindings) -> list:
    """Every typed value an expression can statically be (R6)."""
    if isinstance(node, ast.Name):
        found = list(bindings.get(node.id) or [_classify(node.id)])
    elif isinstance(node, (ast.NamedExpr, ast.Starred, ast.Await)):
        found = _values(node.value, bindings)
    elif isinstance(node, ast.IfExp):
        found = _values(node.body, bindings) + _values(node.orelse, bindings)
    elif isinstance(node, ast.BoolOp):
        found = [v for value in node.values for v in _values(value, bindings)]
    elif isinstance(node, ast.Attribute):
        # Attribute bindings are conservative by name (class/instance/
        # self/setattr), so ``C().o`` is seen even though ``C()`` is not.
        found = list(bindings.get(f".{node.attr}", ()))
        for value in _values(node.value, bindings):
            if value[0] == "mapping":
                found.append(("mapmethod", node.attr, value[1],
                              f"{value[2]}.{node.attr}")
                             if node.attr in _MAP_METHODS else
                             _classify(f"{value[1]}.{node.attr}"
                                       if value[1] else node.attr))
            elif value[-1]:
                found.append(_classify(f"{value[-1]}.{node.attr}"))
    elif isinstance(node, ast.Dict):
        found = [v for key, value in zip(node.keys, node.values)
                 if key is None for v in _values(value, bindings)
                 if v[0] == "mapping"]        # {**os.__dict__} is a copy
    elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
        found = [v for side in (node.left, node.right)
                 for v in _values(side, bindings) if v[0] == "mapping"]
    elif isinstance(node, (ast.Call, ast.Subscript)):
        found = _call_values(node, bindings)
    else:
        return []
    return list(dict.fromkeys(found))


def _effective_call(node, bindings):
    """``operator.call(f, ...)`` is ``f(...)``, however f was bound."""
    while isinstance(node, ast.Call) and node.args and any(
            v[0] == "lookup" and v[1] == "operator.call"
            for v in _values(node.func, bindings)):
        node = ast.Call(func=node.args[0], args=node.args[1:],
                        keywords=node.keywords)
    return node


def _call_values(node, bindings) -> list:
    found = []
    if isinstance(node, ast.Call):
        node = _effective_call(node, bindings)
        for value in _values(node.func, bindings):
            leaf = value[-1].rsplit(".", 1)[-1]
            if value[0] == "lookup" and value[1] in ("vars", "globals",
                                                      "locals"):
                if value[1] == "vars" and node.args:
                    found.extend(("mapping", v[-1], f"{v[-1]}.__dict__")
                                 for v in _values(node.args[0], bindings)
                                 if v[-1])
                else:
                    found.append(("mapping", "", "__builtins__"))
            elif value[0] == "factory":
                names = tuple(_literal(a) for a in (
                    node.args[:1] if value[1] == "methodcaller"
                    else node.args))
                found.append(("getter", value[1], names, ""))
            elif value[0] == "mapmethod" and value[1] == "copy":
                found.append(("mapping", value[2],
                              f"{value[2]}.__dict__" if value[2]
                              else "__builtins__"))
            elif value[0] == "lookup" and value[1] == "dict.copy" \
                    and node.args:
                found.extend(v for v in _values(node.args[0], bindings)
                             if v[0] == "mapping")
            elif leaf in ("dict", "MappingProxyType", "ChainMap",
                          "OrderedDict", "defaultdict"):
                # dict(vars(os)), ChainMap(os.__dict__), dict(**d) copies
                exprs = (node.args[1:] if leaf == "defaultdict"
                         else node.args) + [kw.value for kw in node.keywords
                                            if kw.arg is None]
                found.extend(v for e in exprs
                             for v in _values(e, bindings)
                             if v[0] == "mapping")
    for receiver, name in _lookups(node, bindings):
        if name and receiver is not None:
            found.append(_classify(f"{receiver}.{name}" if receiver else name))
            found.extend(bindings.get(f".{name.rsplit('.', 1)[-1]}", ()))
            if not receiver:      # globals()/locals(): the bare name too
                found.extend(bindings.get(name, ()))
    return found


def _chains(node, bindings=None) -> list:
    """Resolved dotted chains, or the syntactic ones without bindings."""
    if bindings is None:
        if isinstance(node, ast.Name):
            return [node.id]
        if isinstance(node, ast.NamedExpr):
            return _chains(node.value)
        if isinstance(node, ast.Attribute):
            return [f"{c}.{node.attr}" for c in _chains(node.value)]
        if isinstance(node, ast.IfExp):
            return _chains(node.body) + _chains(node.orelse)
        if isinstance(node, ast.BoolOp):
            return [c for v in node.values for c in _chains(v)]
        return []
    return list(dict.fromkeys(v[-1] for v in _values(node, bindings)
                              if v[-1]))


def _dotted(node) -> str:
    chains = _chains(node)
    return chains[0] if chains else _leaf(node)


def _lookups(node, bindings=None) -> list:
    """(receiver chain, '' for a namespace, or None if unseen, literal
    name) pairs a node looks up by string -- judged on the typed value
    of the callee, however it was bound (R6/R7)."""
    bindings = bindings or {}
    if isinstance(node, ast.Subscript):
        return [(v[1], _literal(node.slice))
                for v in _values(node.value, bindings) if v[0] == "mapping"]
    if not isinstance(node, ast.Call):
        return []
    node = _effective_call(node, bindings)
    args, found = node.args, []

    def chains(expr):
        return _chains(expr, bindings) or [None]

    def mappings(expr):
        return [v[1] for v in _values(expr, bindings) if v[0] == "mapping"]

    values = _values(node.func, bindings)
    if not values and _leaf(node.func) in ("__getattribute__", "__getattr__") \
            and args:
        return [(None, _literal(args[-1]))]
    for value in values:
        kind = value[0]
        if kind == "factory":                 # unapplied: the names alone
            found.extend((None, _literal(a)) for a in (
                args[:1] if value[1] == "methodcaller" else args))
        elif kind == "getter" and args:       # stored, now applied
            receivers = mappings(args[0]) if value[1] == "itemgetter" \
                else chains(args[0])
            found.extend((r, n) for r in receivers or [None]
                         for n in value[2])
        elif kind == "mapmethod" and value[1] in ("get", "pop",
                                                  "setdefault",
                                                  "__getitem__") and args:
            found.append((value[2], _literal(args[0])))
        elif kind == "attrmethod" and args:
            found.append((value[1], _literal(args[0])))
        elif kind == "lookup" and (value[1] == "getattr"
                                    or value[1].startswith("object.")) \
                and len(args) >= 2:
            found.extend((r, _literal(args[1])) for r in chains(args[0]))
        elif kind == "lookup" and (value[1].startswith("dict.")
                                    or value[1] == "operator.getitem") \
                and value[1] not in ("dict.copy", "dict.update",
                                     "dict.__setitem__") \
                and len(args) >= 2:
            found.extend((r, _literal(args[1]))
                         for r in mappings(args[0]) or [None])
    return list(dict.fromkeys(found))


def _lookup_chains(bindings: dict, receiver, name: str) -> list:
    if receiver is None:
        return []
    if receiver == "":
        return [_canonical(name)]
    return [_canonical(f"{receiver}.{name}")]   # receiver already resolved


def _ordered_elts(expr):
    """Elements of a literal ordered sequence, or None if not one."""
    if isinstance(expr, (ast.Tuple, ast.List)) \
            and not any(isinstance(e, ast.Starred) for e in expr.elts):
        return list(expr.elts)
    if isinstance(expr, ast.Dict) and all(k is not None for k in expr.keys):
        return list(expr.keys)                # iterating a dict: its keys
    if isinstance(expr, ast.Call) and _leaf(expr.func) in ("tuple", "list") \
            and expr.args:
        return _ordered_elts(expr.args[0])
    return None


def _iter_elts(expr) -> list:
    """Every element a literal iterable can yield (R7)."""
    ordered = _ordered_elts(expr)
    if ordered is not None:
        return ordered
    if isinstance(expr, ast.Set):
        return list(expr.elts)
    if isinstance(expr, ast.IfExp):
        return _iter_elts(expr.body) + _iter_elts(expr.orelse)
    if isinstance(expr, ast.BoolOp):
        return [e for v in expr.values for e in _iter_elts(v)]
    if isinstance(expr, ast.Call) and expr.args:
        leaf = _leaf(expr.func)
        if leaf in ("iter", "reversed", "set", "frozenset"):
            return _iter_elts(expr.args[0])
        if leaf == "enumerate":
            return [ast.Tuple(elts=[ast.Constant(0), e], ctx=ast.Load())
                    for e in _iter_elts(expr.args[0])]
        if leaf == "zip":
            seqs = [_iter_elts(a) for a in expr.args]
            return [ast.Tuple(elts=list(row), ctx=ast.Load())
                    for row in zip(*seqs)] if all(seqs) else []
    return []


def _align(targets, elts, starred, exact: bool) -> list:
    """One sequence aligner: unpacking and ``match``, star included.

    The star capture is a container and binds nothing; the plain targets
    before and after it take the head and tail of a literal subject.
    """
    stars = [i for i, t in enumerate(targets) if starred(t)]
    if not stars:
        return list(zip(targets, elts)) \
            if not exact or len(targets) == len(elts) else []
    if len(stars) > 1 or len(elts) < len(targets) - 1:
        return []
    head, tail = stars[0], len(targets) - stars[0] - 1
    return list(zip(targets[:head], elts[:head])) + \
        list(zip(targets[head + 1:], elts[len(elts) - tail:] if tail else []))


def _match_pairs(pattern, subject) -> list:
    """``match`` captures: as/or, sequence (star included) and mapping
    of a literal subject, and a class pattern's keyword attributes (a
    computed subject's elements stay the container limit)."""
    if isinstance(pattern, ast.MatchAs):
        pairs = [(pattern.name, subject)] if pattern.name else []
        return pairs + (_match_pairs(pattern.pattern, subject)
                        if pattern.pattern else [])
    if isinstance(pattern, ast.MatchOr):
        return [p for one in pattern.patterns
                for p in _match_pairs(one, subject)]
    if isinstance(pattern, ast.MatchSequence):
        elts = _ordered_elts(subject) \
            if isinstance(subject, (ast.Tuple, ast.List)) else None
        return [p for one, elt in _align(
            pattern.patterns, elts or [],
            lambda t: isinstance(t, ast.MatchStar), exact=True)
            for p in _match_pairs(one, elt)] if elts is not None else []
    if isinstance(pattern, ast.MatchMapping) \
            and isinstance(subject, ast.Dict):
        entries = {_literal(k): v for k, v in
                   zip(subject.keys, subject.values) if k is not None}
        return [p for key, one in zip(pattern.keys, pattern.patterns)
                if _literal(key) in entries
                for p in _match_pairs(one, entries[_literal(key)])]
    if isinstance(pattern, ast.MatchClass):
        return [p for attr, one in zip(pattern.kwd_attrs,
                                       pattern.kwd_patterns)
                for p in _match_pairs(one, ast.Attribute(
                    value=subject, attr=attr, ctx=ast.Load()))]
    return []


def _pattern_attributes(tree) -> list:
    """(match node, synthetic attribute) for class-pattern keywords:
    ``case object(stats=s)`` reads ``subject.stats``, an attribute no
    tree walk sees, so each gate judges it by its attribute criterion."""
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Match):
            for case in node.cases:
                found.extend((node, value) for _t, value in
                             _match_pairs(case.pattern, node.subject)
                             if isinstance(value, ast.Attribute)
                             and not hasattr(value, "lineno"))
    return found


def _write_pairs(node) -> list:
    """Namespace writes spelled as calls, as the subscript/attribute
    binding they are: ``setattr``, ``__setattr__``, ``setitem`` and a
    namespace ``update``/``setdefault`` (the subscript target is dropped
    later unless its receiver is a namespace mapping)."""
    leaf, args = _leaf(node.func), node.args
    receiver = node.func.value if isinstance(node.func, ast.Attribute) \
        else None

    def subscript(space, name):
        return ast.Subscript(value=space, slice=ast.Constant(name),
                             ctx=ast.Store())

    if leaf in ("setattr", "__setattr__"):
        if len(args) >= 3 and _literal(args[1]):
            return [(f".{_literal(args[1])}", args[2])]
        if leaf == "__setattr__" and len(args) == 2 and _literal(args[0]):
            return [(f".{_literal(args[0])}", args[1])]
    if leaf in ("setitem", "__setitem__"):
        if len(args) >= 3 and _literal(args[1]):
            return [(subscript(args[0], _literal(args[1])), args[2])]
        if receiver is not None and len(args) == 2 and _literal(args[0]):
            return [(subscript(receiver, _literal(args[0])), args[1])]
    if leaf == "setdefault":
        if receiver is not None and len(args) >= 2 and _literal(args[0]) \
                and _leaf(receiver) not in _MAP_TYPES:
            return [(subscript(receiver, _literal(args[0])), args[1])]
        if len(args) >= 3 and _literal(args[1]):
            return [(subscript(args[0], _literal(args[1])), args[2])]
    if leaf == "update" and receiver is not None:
        return [(subscript(receiver, name), expr)
                for name, expr in _update_entries(args, node.keywords)]
    return []


def _update_entries(args, keywords) -> list:
    entries = [(kw.arg, kw.value) for kw in keywords if kw.arg]
    for arg in args[:1]:
        if isinstance(arg, ast.Dict):
            entries.extend((_literal(k), v) for k, v in
                           zip(arg.keys, arg.values)
                           if k is not None and _literal(k))
        else:
            entries.extend((_literal(e.elts[0]), e.elts[1])
                           for e in _iter_elts(arg)
                           if isinstance(e, (ast.Tuple, ast.List))
                           and len(e.elts) == 2 and _literal(e.elts[0]))
    return entries


def _call_writes(node, bindings) -> list:
    """Writes one call makes, by the typed value of the callee (R7):
    a stored ``setattr``/``setitem``/bound namespace ``update`` writes
    like the inline spelling, which ``_write_pairs`` also covers."""
    node = _effective_call(node, bindings)
    args, found = node.args, list(_write_pairs(node))
    for value in _values(node.func, bindings):
        if value[0] == "writer" and value[1] == "setattr" \
                and len(args) >= 3 and _literal(args[1]):
            found.append((f".{_literal(args[1])}", args[2]))
        elif value[0] == "writer" and value[1] == "bound_setattr" \
                and len(args) == 2 and _literal(args[0]):
            found.append((f".{_literal(args[0])}", args[1]))
        elif value[0] == "writer" and value[1] == "setitem" \
                and len(args) >= 3 and _literal(args[1]):
            found.append((ast.Subscript(value=args[0],
                                        slice=ast.Constant(_literal(args[1])),
                                        ctx=ast.Store()), args[2]))
        elif value[0] == "mapmethod" and value[1] in ("update", "setdefault",
                                                       "__setitem__"):
            entries = _update_entries(args, node.keywords) \
                if value[1] == "update" else \
                [(_literal(args[0]), args[1])] if len(args) >= 2 \
                and _literal(args[0]) else []
            found.extend(((f".{name}" if value[2] else name), expr)
                         for name, expr in entries)
        elif value[0] == "lookup" and value[1] in ("dict.update",
                                                    "dict.setdefault",
                                                    "dict.__setitem__") and args:
            entries = _update_entries(args[1:], node.keywords) \
                if value[1] == "dict.update" else \
                [(_literal(args[1]), args[2])] if len(args) >= 3 \
                and _literal(args[1]) else []
            found.extend((ast.Subscript(value=args[0],
                                        slice=ast.Constant(name),
                                        ctx=ast.Store()), expr)
                         for name, expr in entries)
    return found


def _collect(tree):
    """(binding pairs, import nodes), scope-aware (R7).

    A pair is ``(target, value, mirror)``; ``mirror`` is None outside a
    class body and the class body's ``global``/``nonlocal`` names inside
    one, meaning every other bare name bound there is also a class
    attribute.  Module, function and class bodies collect the same
    forms; a nested function, lambda or comprehension is its own scope,
    while defaults, decorators, bases and annotations are evaluated in
    the containing one.
    """
    pairs, imports = [], []

    def declared(body):
        names, stack = set(), list(body)
        while stack:
            node = stack.pop()
            if isinstance(node, (ast.Global, ast.Nonlocal)):
                names.update(node.names)
            elif not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                                       ast.ClassDef, ast.Lambda)):
                stack.extend(ast.iter_child_nodes(node))
        return frozenset(names)

    def parameters(args, mirror):
        positional = args.posonlyargs + args.args
        pairs.extend((a.arg, d, None) for a, d in zip(
            positional[len(positional) - len(args.defaults):],
            args.defaults))
        pairs.extend((a.arg, d, None) for a, d in
                     zip(args.kwonlyargs, args.kw_defaults) if d)
        every = positional + args.kwonlyargs + \
            [a for a in (args.vararg, args.kwarg) if a]
        for expr in [a.annotation for a in every if a.annotation] + \
                list(args.defaults) + [d for d in args.kw_defaults if d]:
            visit(expr, mirror)       # a walrus here is the outer scope's

    def visit(node, mirror):
        if isinstance(node, ast.ClassDef):
            for expr in list(node.decorator_list) + list(node.bases) + \
                    [kw.value for kw in node.keywords] + \
                    list(getattr(node, "type_params", ())):
                visit(expr, mirror)
            for stmt in node.body:
                visit(stmt, declared(node.body))
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for expr in list(node.decorator_list) + \
                    list(getattr(node, "type_params", ())):
                visit(expr, mirror)
            parameters(node.args, mirror)
            if node.returns:
                visit(node.returns, mirror)
            for stmt in node.body:
                visit(stmt, None)
            return
        if isinstance(node, ast.Lambda):
            parameters(node.args, mirror)
            visit(node.body, None)
            return
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp,
                             ast.GeneratorExp)):
            for index, gen in enumerate(node.generators):
                visit(gen.iter, mirror if index == 0 else None)
                pairs.extend((gen.target, elt, None)
                             for elt in _iter_elts(gen.iter))
                for cond in gen.ifs:
                    visit(cond, None)
            for expr in (getattr(node, "elt", None), getattr(node, "key", None),
                         getattr(node, "value", None)):
                if expr is not None:
                    visit(expr, None)
            return
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            imports.append((node, mirror))
            return
        if isinstance(node, ast.Assign):
            pairs.extend((t, node.value, mirror) for t in node.targets)
        elif isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.NamedExpr)) \
                and node.value is not None:
            pairs.append((node.target, node.value, mirror))
        elif isinstance(node, ast.Match):
            for case in node.cases:
                pairs.extend((t, v, mirror)
                             for t, v in _match_pairs(case.pattern,
                                                      node.subject))
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            pairs.extend((node.target, elt, mirror)
                         for elt in _iter_elts(node.iter))
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            pairs.extend((item.optional_vars, item.context_expr.args[0],
                          mirror) for item in node.items
                         if item.optional_vars is not None
                         and isinstance(item.context_expr, ast.Call)
                         and _leaf(item.context_expr.func)
                         in ("nullcontext", "closing")
                         and item.context_expr.args)
        elif type(node).__name__ == "TypeAlias":
            pairs.append((ast.Attribute(value=node.name, attr="__value__",
                                        ctx=ast.Store()), node.value, None))
        elif isinstance(node, ast.Call):
            pairs.append((node, node, None))   # writes, resolved typed
        for child in ast.iter_child_nodes(node):
            visit(child, mirror)

    visit(tree, None)
    # Only a call that can be a writer enters the fixpoint: a syntactic
    # write, a bound name/attribute (a stored writer), or operator.call.
    bound = set()
    for target, _v, mirror in pairs:
        for node in ast.walk(target) if isinstance(target, ast.AST) \
                and not isinstance(target, ast.Call) else ():
            if isinstance(node, ast.Name):
                bound.add(node.id)
                if mirror is not None:
                    bound.add(f".{node.id}")
            elif isinstance(node, ast.Attribute):
                bound.add(f".{node.attr}")
        if isinstance(target, str):
            bound.add(target)
            if mirror is not None:
                bound.add(f".{target}")
    for node, _mirror in imports:
        bound.update(a.asname or a.name.split(".")[0] for a in node.names)

    def candidate(node):
        if _write_pairs(node) or _leaf(node.func) in ("call", "setattr"):
            return True
        if isinstance(node.func, ast.Name):
            return node.func.id in bound
        if isinstance(node.func, ast.Attribute):
            return f".{node.func.attr}" in bound
        return True

    return [pair for pair in pairs if not isinstance(pair[0], ast.Call)
            or candidate(pair[0])], imports


def _add(bindings: dict, name: str, values, mirror=None) -> bool:
    names = [name] + ([f".{name}"] if mirror is not None
                      and name not in mirror
                      and not name.startswith(".") else [])
    changed = False
    for one in names:
        merged = tuple(dict.fromkeys(bindings.get(one, ()) + tuple(values)))
        if values and merged != bindings.get(one):
            bindings[one] = merged
            changed = True
    return changed


def _propagate_aliases(bindings: dict, pairs: list) -> dict:
    def flatten(target, value):
        if isinstance(target, ast.Call):
            for t, v in _call_writes(target, bindings):
                yield from flatten(t, v)
        elif isinstance(target, str):
            yield target, value
        elif isinstance(target, (ast.Tuple, ast.List)) \
                and isinstance(value, ast.Set):
            for t in target.elts:     # unordered: any target, any element
                if not isinstance(t, ast.Starred):
                    for elt in value.elts:
                        yield from flatten(t, elt)
        elif isinstance(target, (ast.Tuple, ast.List)) \
                and _ordered_elts(value) is not None:
            for t, v in _align(target.elts, _ordered_elts(value),
                               lambda x: isinstance(x, ast.Starred),
                               exact=False):
                yield from flatten(t, v)
        elif isinstance(target, ast.Name):
            yield target.id, value
        elif isinstance(target, ast.Attribute):
            yield f".{target.attr}", value
        elif isinstance(target, ast.Subscript) and _literal(target.slice):
            for space in _values(target.value, bindings):
                if space[0] == "mapping":     # vars(c)['o'] / globals()['o']
                    yield (_literal(target.slice) if not space[1]
                           else f".{_literal(target.slice)}"), value

    for name in _LOOKUP_BUILTINS + _BANNED_BUILTINS + ("object", "dict"):
        bindings.setdefault(name, (_classify(name),))
    for _ in range(len(pairs) + 2):
        changed = False
        for target, value, mirror in pairs:
            for name, expr in flatten(target, value):
                changed |= _add(bindings, name,
                                tuple(_values(expr, bindings)), mirror)
        if not changed:
            break
    return bindings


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
                "_BANNED_PREFIXES", "_BANNED_MODULES", "_OLD_LEAVES",
                "_PROSE_LEAVES")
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
    pairs, imports = _collect(tree)   # R7, as the core: one collector
    for node, mirror in imports:
        if isinstance(node, ast.Import):
            for a in node.names:
                _add(bindings, a.asname or a.name.split(".")[0],
                     (_classify(a.name if a.asname
                                else a.name.split(".")[0]),), mirror)
        elif not node.level and node.module:
            for a in node.names:
                if a.name != "*":
                    _add(bindings, a.asname or a.name,
                         (_classify(f"{node.module}.{a.name}"),), mirror)

    _propagate_aliases(bindings, pairs)

    def judge_attribute(node, attr):
        resolved = _chains(attr, bindings)
        if any(_dangerous(r) for r in resolved) \
                or attr.attr in _PROCESS_LEAVES \
                or (not is_gate and attr.attr in _OLD_LEAVES
                    and attr.attr not in _PROSE_LEAVES):
            problems.append(f"{filename}:{node.lineno}: process spawning or "
                            f"old-stack reference {resolved or attr.attr} "
                            "in the new chain")

    for match_node, attr in _pattern_attributes(tree):
        judge_attribute(match_node, attr)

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
        if isinstance(node, ast.Attribute):
            judge_attribute(node, node)
        for receiver, name in _lookups(node, bindings):
            if not name:
                continue
            chains = _lookup_chains(bindings, receiver, name)
            if set(name.split(".")) & _LOOKUP_LEAVES or any(
                    _dangerous(c) or _banned(c) for c in chains) \
                    or _literal_is_old(name):
                problems.append(f"{filename}:{getattr(node, 'lineno', 0)}: "
                                f"literal lookup of banned attribute {name!r}")
        if isinstance(node, ast.Call):
            call = _effective_call(node, bindings)
            dotted = _dotted(call.func)
            resolved = _chains(call.func, bindings)
            if dotted.rsplit(".", 1)[-1] in _BANNED_CALLS or any(
                    r.rsplit(".", 1)[-1] in _BANNED_CALLS for r in resolved):
                problems.append(f"{filename}:{node.lineno}: dynamic loading {dotted}")
            if any(_dangerous(r) or r.split(".")[0] in _BANNED_MODULES
                   for r in resolved):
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
    if not isinstance(anchor, dict) or set(anchor) != {"rows", "head_record_sha256"} \
            or type(anchor["rows"]) is not int or anchor["rows"] < 0 \
            or not (anchor["head_record_sha256"] is None or (
                isinstance(anchor["head_record_sha256"], str)
                and re.fullmatch(r"[0-9a-f]{64}", anchor["head_record_sha256"]))):
        return ["anchor must be {rows: int >= 0, head_record_sha256: sha256 or None}"]
    if anchor["rows"] != len(rows):
        problems.append(f"row count {len(rows)} != anchored {anchor['rows']}")
    head = rows[-1].get("record_sha256") if rows and isinstance(rows[-1], dict) else None
    if head != anchor["head_record_sha256"]:
        problems.append("head_record_sha256 does not match the anchor")
    for index, row in enumerate(rows):
        if not isinstance(row, dict) or not {"previous_record_sha256",
                                              "record_sha256"} <= set(row):
            problems.append(f"row {index}: chain keys missing"); continue
        if index and isinstance(rows[0], dict) and set(row) != set(rows[0]):
            # R4: one book, one row shape.  The driver judges no meaning,
            # but a trial row in a run file (or any second shape) is a
            # mixed book by key set alone; the core names the books.
            problems.append(f"row {index}: key set differs from row 0 "
                            "(mixed ledger book)")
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
    if existing and set(row) != set(existing[0]):
        raise CleanChainError("row key set differs from this ledger's rows "
                              "(mixed ledger book; run and trial books are "
                              "separate files)")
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
