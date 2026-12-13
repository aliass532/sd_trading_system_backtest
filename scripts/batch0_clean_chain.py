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
# SG-10: this parser is advisory.  The load-bearing gate/driver and their
# registry are classified here so the old corpus still sees a complete
# tree, but they are judged by clean_chain_gate.py, not by this parser.
GATED_NEW = {"scripts/clean_chain_gate.py", "scripts/clean_chain_driver.py",
             "scripts/clean_chain_registry.json",
             "scripts/legacy_migration.md"}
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


# R5/R6/R7/R8: one typed-value resolver, not a list of spellings a probe used.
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
# R8 (the R7 cross terms): normalisation was still per consumer, so a
# sequence wrapped in a walrus/conditional/boolean/literal star or
# concatenation bound nothing, ``nullcontext`` and the iteration builtins
# were recognised by spelling, a namespace ``|=`` wrote nothing,
# ``methodcaller('get', name)`` judged only ``get``, the mapping twins
# stopped short, and a literal starred argument was never expanded.
# There is therefore ONE sequence normaliser (``_sequences``: every
# alternative a literal sequence expression can be, through walrus,
# conditional/boolean branches, literal stars, concatenation/repetition
# and set/dict merges, and the sequence builtins below by their bound
# KIND -- aliased, stored, ``builtins.``, keyword and starred forms
# included), consumed by unpacking, loops, comprehensions, ``match``
# (matchable sequences only: a set/dict/iterator subject does not match
# a sequence pattern), namespace-write entries and call arguments alike;
# ONE literal-mapping normaliser (``_mappings``: dict literal, ``**``,
# ``|`` merge, mapping constructor, literal pairs/``zip``, wrapped the
# same way) for ``match`` mappings, ``**`` arguments and every namespace
# write; and ONE call normaliser (``_call_variants``: literal ``*``/``**``
# expanded, ``operator.call`` unwrapped) feeding lookups, writes and each
# gate's call criterion.  ``nullcontext``/``closing`` are a context kind
# (alias/stored/keyword/starred/``__enter__``), namespace writes cover
# subscript/``update``/``setdefault``/``setitem``/``|=``/direct
# ``__dict__`` assignment/``setattr``/``methodcaller`` and merging a
# whole namespace mapping, a ``methodcaller`` is judged by the method it
# calls with its literal arguments (mapping ``get``/``__getitem__``/
# ``pop``/``setdefault``, ``__getattribute__``, a direct method, and its
# writes), and the mapping-type twins are the standard-library mapping
# types whose unbound methods apply (``dict``/``OrderedDict``/
# ``defaultdict``/``Counter``/``UserDict``/``ChainMap``/
# ``MappingProxyType``/``Mapping``/``MutableMapping``, runtime-checked).
# Binding tasks are resolved inside the fixpoint, never at collection
# time, because an aliased builtin is only known once bindings are.
# An unknown starred segment or an unordered sequence binds its known
# elements conservatively (any plain target), like a set unpacking.
# R9 (the R8 cross term): a ``**`` argument still expanded to its
# literal entries alone, so a whole namespace merged that way
# (``c.__dict__.update(**os.__dict__)``) lost its mapping kind -- or
# vanished outright when wrapped (``**{**ns}``, ``**dict(ns)``), whose
# literal entries are an empty list, not no mapping.  The call
# normaliser therefore keeps the residual ``**`` beside the entries it
# expands whenever the spread can be a namespace mapping, and every
# consumer of a spread judges that residual by the same criterion as
# the positional spelling: namespace writes (bound, stored, unbound
# twin, ``methodcaller``, ``operator.call``), mapping constructors and
# copies, dict-literal/``|`` merges and ``match`` subjects, and the
# keyword consumers (contexts, sequence builtins, each gate's call
# criterion) through the expanded entries.  ``__ior__``/``__or__`` and
# ``operator.ior``/``or_`` are the ``|=``/``|`` merge spelled as calls,
# and a namespace ``.items()`` is that namespace's pairs; the
# positional-only writers (``setdefault``/``setitem``/``setattr``,
# runtime-checked: they take no keyword arguments) have no ``**``
# spelling to judge.
# R10 (the R9 consumer axis): the spread kind travelled, but only to the
# consumers the existing code branches named, so an ordinary standard-
# library construction lost it again -- ``SimpleNamespace(**os.__dict__)``,
# ``argparse.Namespace``, ``type('C', (), dict(**ns))``, ``__ror__``,
# ``list(ns.items())``, ``UserDict(...).data``, ``{}.__class__`` and a
# lookup default (``d.setdefault('d', dict(**ns))``).  A constructed
# object is therefore a KIND (``built``: the namespace spaces and literal
# entries it was built from, beside those spaces' own chains), judged by
# the same attribute/subscript/lookup/``vars``/instantiation criteria as
# the namespace itself, and mapping operations are one symmetric family:
# ``__or__``/``__ror__``/``__ior__``/``|``/``|=``, ``copy``/``items`` in
# their bound, unbound, ``methodcaller`` and sequence-reconstructed
# (``list``/``tuple``/starred literal) spellings, a mapping's ``.data``,
# the class of a mapping or literal (``type(c.__dict__)`` is ``dict``),
# and the default a ``get``/``pop``/``setdefault``/``getattr`` can return.
# Constructor entries also write the attribute namespace, like a literal
# ``setattr``.  Still not covered, by name: ``types.new_class`` exec
# bodies, ``namedtuple``/``make_dataclass`` field defaults, ``ChainMap``
# ``.maps`` elements and ``copy.copy`` -- the stated limits below.
# R11 (the R10 language/standard-library axis): a kind still stopped at
# the consumers the branches named -- a class STATEMENT inheriting a
# built class (and ``super()``), the class of an empty constructed
# object, ``ChainMap.new_child``/``parents``, ``fromkeys``, items
# repeated or in a set, ``zip(keys, values)``, a stored bound lookup.
# The fix is by kind, not by spelling list: every mapping (literal,
# constructed, derived) is one kind carrying its namespace spaces,
# literal entries and class, so its bound methods, views and derived
# mappings exist however reached; a constructed object carries its
# class (empty included), so ``__class__``/``type(x)`` reflect back to
# the constructor or metaclass; a class statement binds its name to its
# bases' kinds beside an empty class, and ``super`` resolves to them;
# a literal attribute/item lookup (``getattr``, ``attrgetter``,
# ``__getattribute__``, ``methodcaller``, unbound twin, ``get``) is the
# same attribute/subscript node judged by the same code; sequence
# reconstruction keeps a mapping or view through repetition, slicing,
# set operations and ``zip`` of matching keys and values.  The limits
# named above and below are unchanged: ``types.new_class`` exec bodies,
# ``namedtuple``/``make_dataclass`` field defaults, ``ChainMap.maps``
# elements, ``copy.copy``, computed names, container elements beyond a
# literal mapping's own entries, caller callables and genexp producers.
#
# A computed, concatenated or decoded name, a container element (a
# sequence or dict stored in a name, star/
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
                "update", "__setitem__", "__ior__", "__or__", "__ror__",
                "items", "keys", "values", "new_child", "__iter__",
                "__reversed__")
# R11: the mapping methods whose result is that mapping again (a copy,
# its pairs, a merge, a ChainMap child), and the lookup methods whose
# result is an entry or a default.  One family, every spelling.
_MAP_DERIVED = ("copy", "items", "__or__", "__ior__", "__ror__", "new_child")
_MAP_LOOKUPS = ("get", "pop", "setdefault", "__getitem__")
_MAP_TYPES = ("dict", "MappingProxyType", "Mapping", "MutableMapping",
              "OrderedDict", "defaultdict", "Counter", "UserDict",
              "ChainMap")   # R8: every stdlib mapping twin, not four
_SEQUENCE_BUILTINS = ("tuple", "list", "set", "frozenset", "iter",
                      "reversed", "enumerate", "zip", "sorted", "filter")
_CONTEXTS = ("nullcontext", "closing")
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
    parts = c.split(".")
    if len(parts) > 8:
        # A self-referential alias (``node = node.value``) must not grow
        # the fixpoint for ever; every criterion here is a root/prefix
        # or a leaf, so the head and the leaf are the whole judgement.
        c = ".".join(parts[:5] + parts[-3:])
    receiver, _, leaf = c.rpartition(".")
    if leaf == "__call__" and receiver:
        return _classify(receiver)      # g.__call__(...) is g(...)
    if c in ("sys.modules", "__builtins__"):
        return ("mapping", "", c)
    if leaf == "__dict__" and receiver:
        return ("mapping", receiver, c)
    if leaf == "__class__" and receiver \
            and _classify(receiver)[0] == "mapping":
        return ("chain", "dict")   # type(c.__dict__) / c.__dict__.__class__
    if leaf == "__class__" and receiver.rsplit(".", 1)[-1] in \
            _MAP_TYPES + _SEQUENCE_BUILTINS + ("object", "type", "str",
                                               "SimpleNamespace", "Namespace",
                                               "ABCMeta", "super"):
        return ("lookup", "type", "type")   # a class's class is its metaclass
    if leaf == "parents" and receiver and _classify(receiver)[0] == "mapping":
        return _classify(receiver)
    if leaf == "fromkeys" and receiver:
        # R11: a classmethod of every mapping type (and of a mapping
        # instance), never an unbound receiver-first method.
        head = receiver.rsplit(".", 1)[-1]
        return ("fromkeys", head if head in _MAP_TYPES else "dict", c)
    if leaf == "SimpleNamespace" or c == "argparse.Namespace":
        return ("ctor", leaf, c)   # R10: namespace object constructor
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
    if leaf == "getitem" or c in ("operator.call", "operator.ior",
                                    "operator.or_"):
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
    if leaf in _SEQUENCE_BUILTINS and receiver in ("", "builtins"):
        return ("sequence", leaf, c)      # R8: by kind, never spelling
    if leaf in _CONTEXTS and receiver in ("", "contextlib"):
        return ("context", leaf, c)
    if c in ("type", "builtins.type") or leaf == "ABCMeta":
        return ("lookup", "type", c)   # ABCMeta(name, bases, ns) is type(...)
    if c in ("super", "builtins.super"):
        return ("lookup", "super", c)
    if leaf in ("chain", "islice", "cycle", "from_iterable") and "itertools" in c:
        return ("lookup", f"itertools.{leaf}", c)
    return ("chain", c)


def _literal_class(expr) -> str:
    """The class a literal (or plain constructor call) plainly is (R10):
    ``{}.__class__`` and ``type({})`` are ``dict``, ``[].__class__`` is
    ``list`` -- a constructor reached through its instance."""
    while isinstance(expr, ast.NamedExpr):
        expr = expr.value
    kinds = {ast.Dict: "dict", ast.List: "list", ast.Tuple: "tuple",
             ast.Set: "set"}
    if type(expr) in kinds:
        return kinds[type(expr)]
    if isinstance(expr, ast.Constant):
        return type(expr.value).__name__
    if isinstance(expr, ast.Call) and _leaf(expr.func) in \
            _MAP_TYPES + _SEQUENCE_BUILTINS + ("str", "object"):
        return _leaf(expr.func)
    return ""


def _map_parts(value):
    """(namespace spaces, literal entries) of a mapping-like kind."""
    if value[0] == "mapping":
        return (value[1],), ()
    if value[0] in ("builtmap", "built"):
        return value[1], value[2]
    return None


def _as_map(spaces, entries, klass=""):
    """One mapping kind (R11): its spaces, entries and class, beside a
    plain namespace mapping per space so every older consumer -- merges,
    spreads, lookups, writes -- judges the same value."""
    spaces = tuple(dict.fromkeys(spaces))
    entries = tuple(dict.fromkeys(entries))
    return [("builtmap", spaces, entries, klass, "")] + [
        ("mapping", o, f"{o}.__dict__" if o else "__builtins__")
        for o in spaces]


def _combine_maps(exprs, bindings, klass=""):
    """The mapping several mapping/pairs expressions make together."""
    spaces, entries = [], []
    for expr in exprs:
        for value in _values(expr, bindings):
            parts = _map_parts(value) if value[0] != "built" else None
            if parts:
                spaces.extend(parts[0])
                entries.extend(parts[1])
        entries.extend(_entries(expr, bindings))
    return _as_map(spaces, entries, klass)


def _item_values(spaces, entries, name, bindings):
    """What one literal key of a mapping can be: its entry, or that
    name in each namespace space it carries."""
    return [v for key, expr in entries if key == name
            for v in _values(expr, bindings)] + [
        _classify(f"{o}.{name}" if o else name) for o in spaces]


def _class_of(value):
    """The class a typed value plainly is an instance of (R11), so a
    constructor is reachable through any of its instances -- empty
    included -- and a class through its metaclass."""
    if value[0] == "built":
        if value[3] == "type":
            return [("lookup", "type", "type")]
        if value[3] == "instance":
            return [("built", value[1], value[2], "type", "")]
        return [_classify(value[3])] if value[3] else []
    if value[0] == "builtmap":
        return [_classify(value[3])] if value[3] else [("chain", "dict")]
    if value[0] == "mapping":
        return [("chain", "dict")]
    if value[0] in ("ctor", "lookup", "sequence", "factory", "context") \
            or value[-1].rsplit(".", 1)[-1] in _MAP_TYPES \
            + _SEQUENCE_BUILTINS + ("object", "type", "str", "ABCMeta"):
        return [("lookup", "type", "type")]
    return []


def _attr_of_value(value, attr, bindings):
    """One attribute of one typed value (R11): the single place a dotted
    attribute, a literal ``getattr``/``attrgetter``/``__getattribute__``
    and a ``methodcaller`` all read through."""
    if attr == "__call__":
        # g.__call__ is g; type.__call__(C, ...) instantiates C.
        return [("typecall", "", "")] if value[:2] == ("lookup", "type") \
            else [value]
    if attr == "__new__":
        return [("new", value, "")]
    if attr in ("__getattribute__", "__getattr__"):
        found = [("boundattr", value, "")]
        if value[0] in ("ctor",) or value[:2] == ("lookup", "type") or \
                value[-1].rsplit(".", 1)[-1] in _MAP_TYPES \
                + _SEQUENCE_BUILTINS + ("object", "type", "str", "ABCMeta",
                                        "__class__", "ModuleType"):
            found.append(("lookup", f"object.{attr}", ""))  # unbound, 2 args
        return found
    if attr == "__class__":
        return _class_of(value)
    if value[0] == "built":
        spaces, entries = value[1], value[2]
        if attr == "__dict__":
            return _as_map(spaces, entries)
        if attr == "__base__" and value[3] in ("type", "instance"):
            return [("built", spaces, entries, "type", "")]
        return _item_values(spaces, entries, attr, bindings)
    if value[0] == "builtmap":
        spaces, entries, klass = value[1], value[2], value[3]
        if attr in _MAP_METHODS:
            return [("builtmethod", attr, spaces, entries, klass, "", "")]
        if attr == "fromkeys":
            return [("fromkeys", klass if klass in _MAP_TYPES else "dict", "")]
        if attr in ("data", "parents"):   # UserDict.data / ChainMap.parents
            return _as_map(spaces, entries, klass)
        if attr == "maps":
            return []               # ChainMap.maps elements: stated limit
        return _item_values(spaces, entries, attr, bindings)
    if value[0] == "mapping":
        if attr in ("data", "parents"):
            return [value]
        if attr == "fromkeys":
            return [("fromkeys", "dict", "")]
        if attr in _MAP_METHODS:
            return [("mapmethod", attr, value[1], f"{value[2]}.{attr}")]
        return [_classify(f"{value[1]}.{attr}" if value[1] else attr)]
    if value[0] == "view" and attr == "mapping":
        return _as_map(value[2], value[3])   # dict_keys.mapping is the dict
    if attr == "fromkeys":
        head = value[-1].rsplit(".", 1)[-1]
        return [("fromkeys", head if head in _MAP_TYPES else "dict", "")]
    found = [_classify(f"{value[-1]}.{attr}")] if value[-1] else []
    if attr in _MAP_METHODS and value[0] == "chain":
        # An unseen receiver's mapping method is still that method:
        # cfg.get('x', default) can return the default (R10, by kind).
        found.append(("builtmethod", attr, (), (), "", "", ""))
    return found


_RESOLVING = set()


def _values(node, bindings) -> list:
    """Every typed value an expression can statically be (R6).  A
    self-referential entry (a dict holding a lookup of itself, flat
    bindings included) resolves to nothing further, never for ever."""
    key = (id(node), id(bindings))
    if key in _RESOLVING:
        return []
    _RESOLVING.add(key)
    try:
        return _values_inner(node, bindings)
    finally:
        _RESOLVING.discard(key)


def _values_inner(node, bindings) -> list:
    if isinstance(node, ast.Name):
        found = list(bindings.get(node.id) or [_classify(node.id)])
        # R8/R11: a mapping merged into globals()/locals() binds every
        # bare name it holds, its literal entries included.
        found.extend(v for m in bindings.get("", ())
                     if m[0] in ("mapping", "builtmap")
                     for v in _item_values(*_map_parts(m), node.id, bindings))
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
        found.extend(v for m in bindings.get(".", ())
                     if m[0] in ("mapping", "builtmap")
                     for v in _item_values(*_map_parts(m), node.attr,
                                           bindings))
        if node.attr == "__class__" and _literal_class(node.value):
            found.append(_classify(_literal_class(node.value)))
        for value in _values(node.value, bindings):
            for held in _attr_of_value(value, node.attr, bindings):
                if held[0] == "builtmethod" and isinstance(node.value, ast.Name):
                    held = held[:5] + (node.value.id, "")  # a stored writer's dict
                found.append(held)
    elif isinstance(node, ast.Dict):
        # R11: a literal mapping is the mapping kind, entries and all,
        # so ``{'o': os}.items()``, ``{}.get`` and ``{**ns}`` are one.
        spaces, entries = [], list(_entries(node, bindings))
        for key, value in zip(node.keys, node.values):
            if key is None:
                for m in _values(value, bindings):
                    if m[0] in ("mapping", "builtmap"):
                        spaces.extend(_map_parts(m)[0])
                        entries.extend(_map_parts(m)[1])
        found = _as_map(spaces, entries, "dict")
    elif isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        found = [v for elt in node.elts if isinstance(elt, ast.Starred)
                 for v in _values(elt.value, bindings)
                 if v[0] in ("mapping", "builtmap", "view")]
    elif isinstance(node, ast.BinOp) and isinstance(
            node.op, (ast.BitOr, ast.Add, ast.Sub, ast.BitAnd, ast.BitXor)):
        # A merge, a pairs concatenation and a view set operation are
        # that mapping again (R11).
        sides = [_values(side, bindings) for side in (node.left, node.right)]
        maps = [v for side in sides for v in side
                if v[0] in ("mapping", "builtmap")]
        found = _as_map([o for v in maps for o in _map_parts(v)[0]],
                        [e for v in maps for e in _map_parts(v)[1]]) \
            if maps else []
        found.extend(v for side in sides for v in side if v[0] == "view")
    elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mult):
        # list(ns.items()) * 1 and 1 * list(ns.items()) (R11).
        found = [v for side in (node.left, node.right)
                 for v in _values(side, bindings)
                 if v[0] in ("mapping", "builtmap", "view")]
    elif isinstance(node, (ast.Call, ast.Subscript)):
        found = _call_values(node, bindings)
    else:
        return []
    return list(dict.fromkeys(found))

def _call_variants(node, bindings) -> list:
    """One call normaliser (R8): every call a node can statically be.

    A literal starred argument expands through the one sequence
    normaliser (``getattr(*(os, 'system'))``, several stars, a star
    wrapped in a walrus/conditional/concatenation -- one variant per
    alternative), a literal ``**`` through the one mapping normaliser,
    and ``operator.call(f, ...)`` is ``f(...)`` however ``f`` was bound.
    A spread that can be a namespace mapping keeps its residual ``**``
    beside the entries it expands (R9): the entries of ``**{**ns}`` are
    an empty list, not no mapping, so the kind must travel to every
    consumer.  An unknown star or ``**`` stays as spelled.
    Lookups, writes, call values and each gate's call criterion all
    consume this, so no consumer re-reads raw ``args``.
    """
    if not isinstance(node, ast.Call):
        return [node]
    arg_variants = [[]]
    for arg in node.args:
        options = [list(elts) for _m, _o, elts, _e in
                   _sequences(arg.value, bindings)] \
            if isinstance(arg, ast.Starred) else []
        arg_variants = [v + o for v in arg_variants
                        for o in options or [[arg]]][:32]
    kw_variants = [[]]
    for kw in node.keywords:
        # R9: entries AND kind -- a namespace spread stays as a residual
        # ``**`` next to whatever literal entries it also carries.
        residual = [kw] if kw.arg is None and any(
            v[0] in ("mapping", "builtmap") for v in _values(kw.value, bindings)) else []
        options = [[ast.keyword(arg=name, value=expr)
                    for name, expr in entries] + residual
                   for entries in _mappings(kw.value, bindings)] \
            if kw.arg is None else []
        kw_variants = [v + o for v in kw_variants
                       for o in options or [[kw]]][:32]
    found = []
    for args in arg_variants:
        for keywords in kw_variants:
            call = ast.Call(func=node.func, args=args, keywords=keywords)
            if args and any(v[0] == "lookup" and v[1] == "operator.call"
                            for v in _values(node.func, bindings)):
                found.extend(_call_variants(
                    ast.Call(func=args[0], args=args[1:],
                             keywords=keywords), bindings))
            else:
                found.append(call)
    return found[:32]


def _keyword(node, name):
    return next((kw.value for kw in node.keywords if kw.arg == name), None)


def _context_values(expr, bindings) -> list:
    """What a ``nullcontext``/``closing`` expression enters as (R8), by
    the bound kind of the factory: aliased, stored, keyword, starred or
    wrapped in a walrus/conditional/boolean.  An ordinary context
    manager's ``__enter__`` result stays the stated limit."""
    if isinstance(expr, ast.NamedExpr):
        return _context_values(expr.value, bindings)
    if isinstance(expr, ast.IfExp):
        return _context_values(expr.body, bindings) + \
            _context_values(expr.orelse, bindings)
    if isinstance(expr, ast.BoolOp):
        return [e for v in expr.values for e in _context_values(v, bindings)]
    found = []
    if isinstance(expr, ast.Call):
        for call in _call_variants(expr, bindings):
            for value in _values(call.func, bindings):
                if value[0] == "context":
                    entered = call.args[0] if call.args else _keyword(
                        call, "enter_result" if value[1] == "nullcontext"
                        else "thing")
                    if entered is not None:
                        found.append(entered)
    return found


def _constructed(call, bindings) -> list:
    """The built object one ordinary construction makes (R10/R11).

    ``types.SimpleNamespace`` / ``argparse.Namespace`` (however bound:
    from-import, alias, stored, ``getattr``, an instance's ``__class__``)
    from their keywords and residual ``**``, and three-argument
    ``type(name, bases, mapping)`` -- ``ABCMeta`` and a class's own
    metaclass included -- from its class mapping and any base.  The kind
    carries the namespace spaces, literal entries AND its class, empty
    construction included, so ``__class__``/``type(x)`` reflect back; a
    base that is itself a constructor or mapping type travels beside it
    (a ``dict`` subclass constructs mappings).
    """
    found = []
    for value in _values(call.func, bindings):
        spaces, entries, inherited = [], [], []
        if value[0] == "ctor":
            exprs = [kw.value for kw in call.keywords if kw.arg is None]
            entries = [(kw.arg, kw.value) for kw in call.keywords if kw.arg]
            klass = value[-1]
        elif value[0] == "lookup" and value[1] == "type" \
                and len(call.args) >= 3:
            exprs = [call.args[2]]
            entries = _entries(call.args[2], bindings)
            klass = "type"
            bases = call.args[1]
            elts = [e for _m, _o, es, _x in _sequences(bases, bindings)
                    for e in es] or [bases]
            for elt in elts:
                for base in _values(elt, bindings):
                    if base[0] == "built":
                        spaces.extend(base[1])
                        entries.extend(base[2])
                    elif base[0] in ("ctor", "lookup") or \
                            base[-1].rsplit(".", 1)[-1] in _MAP_TYPES:
                        inherited.append(base)
        else:
            continue
        for expr in exprs:
            for m in _values(expr, bindings):
                if m[0] in ("mapping", "builtmap"):
                    spaces.extend(_map_parts(m)[0])
                    entries.extend(_map_parts(m)[1])
        spaces = tuple(dict.fromkeys(spaces))
        found.append(("built", spaces, tuple(dict.fromkeys(entries)),
                      klass, ""))
        found.extend(_classify(o) for o in spaces if o)
        found.extend(inherited)
    return found


def _synthetic_attr(expr, name):
    return ast.Attribute(value=expr, attr=name, ctx=ast.Load())


def _map_method_values(method, spaces, entries, klass, args, bindings):
    """What one mapping method call can return (R11), bound, unbound,
    ``methodcaller`` or stored: a derived mapping, a keys/values view,
    or an entry -- the default is added by the caller."""
    if method in _MAP_DERIVED:
        others = list(args[:1]) if method in ("__or__", "__ior__", "__ror__",
                                              "new_child") else []
        merged = _combine_maps(others, bindings) if others else []
        found = _as_map(
            list(spaces) + [o for v in merged if v[0] == "builtmap"
                            for o in v[1]],
            list(entries) + [e for v in merged if v[0] == "builtmap"
                             for e in v[2]], klass)
        if method == "items":
            found.append(("view", "items", tuple(spaces), tuple(entries), ""))
        return found
    if method in ("keys", "values", "__iter__", "__reversed__"):
        return [("view", "values" if method == "values" else "keys",
                 tuple(spaces), tuple(entries), "")]
    if method in _MAP_LOOKUPS and args and _literal(args[0]):
        return _item_values(spaces, entries, _literal(args[0]), bindings)
    return []


def _paired_kind(args, bindings):
    """``zip`` of one mapping's keys and values is its pairs (R11);
    a literal zip is its literal entries.  Keys and values must be the
    same mapping's, so an unrelated zip stays ordinary."""
    if len(args) < 2:
        return []
    def sides(expr, want):
        out = []
        for value in _values(expr, bindings):
            if value[0] == "view" and value[1] == want:
                out.append((value[2], value[3]))
            elif want == "keys" and value[0] in ("mapping", "builtmap"):
                out.append(_map_parts(value))
        return out
    found = []
    for spaces, entries in sides(args[0], "keys"):
        for other_spaces, other_entries in sides(args[1], "values"):
            if (spaces and spaces == other_spaces) or \
                    (entries and entries == other_entries) or \
                    (set(spaces) & set(other_spaces)):
                found.extend(_as_map(list(spaces) + list(other_spaces),
                                     list(entries) + list(other_entries)))
    return found


def _fromkeys_values(klass, args, bindings):
    """``dict.fromkeys(['o'], os)`` and its twins (R11): literal keys,
    however sequenced, each holding the one value."""
    if not args:
        return []
    names = []
    if isinstance(args[0], ast.Constant) and isinstance(args[0].value, str):
        names = list(args[0].value)
    for _m, _o, elts, _x in _sequences(args[0], bindings):
        names.extend(_literal(e) for e in elts if _literal(e))
    for value in _values(args[0], bindings):
        if value[0] == "view":
            names.extend(name for name, _e in value[3])
        elif value[0] == "builtmap":
            names.extend(name for name, _e in value[2])
    held = args[1] if len(args) > 1 else ast.Constant(None)
    return _as_map((), [(name, held) for name in dict.fromkeys(names)], klass)


def _call_values(node, bindings) -> list:
    if isinstance(node, ast.Subscript):
        if isinstance(node.slice, ast.Slice):
            return [v for v in _values(node.value, bindings)
                    if v[0] in ("mapping", "builtmap", "view")]
        found = _found_values(node, bindings)
        if _literal(node.slice):
            for value in _values(node.value, bindings):
                if value[0] in ("mapping", "builtmap"):
                    found.extend(_item_values(*_map_parts(value),
                                              _literal(node.slice), bindings))
        return list(dict.fromkeys(found))
    # R11: a zero-argument ``super()`` was bound by the collector to the
    # enclosing class statement's bases, by this node's identity.
    contextual = list(bindings.get(f" super:{id(node)}", ()))
    found = list(contextual)
    for node in _call_variants(node, bindings):
        if isinstance(node.func, ast.Attribute) \
                and node.func.attr == "__enter__":
            found.extend(v for e in _context_values(node.func.value,
                                                    bindings)
                         for v in _values(e, bindings))
        if isinstance(node.func, ast.Attribute) \
                and node.func.attr in ("__or__", "__ior__", "__ror__"):
            # ``{} | ns`` spelled as a call, either side plain.
            exprs = [node.func.value] + node.args[:1]
            if any(v[0] in ("mapping", "builtmap") for e in exprs
                   for v in _values(e, bindings)):
                found.extend(_combine_maps(exprs, bindings))
        for value in _values(node.func, bindings):
            leaf = value[-1].rsplit(".", 1)[-1]
            if value[0] == "typecall" and node.args:
                found.extend(_call_values(ast.Call(
                    func=node.args[0], args=list(node.args[1:]),
                    keywords=node.keywords), bindings))
            elif value[0] == "new" and node.args:
                # object.__new__(C), C.__new__(C), type.__new__(type, ...)
                if value[1][:2] == ("lookup", "type") and len(node.args) >= 4:
                    found.extend(_constructed(ast.Call(
                        func=ast.Name(id="type", ctx=ast.Load()),
                        args=list(node.args[1:4]), keywords=[]), bindings))
                for target in _values(node.args[0], bindings):
                    if target[0] == "built":
                        found.append(("built", target[1], target[2],
                                      "instance" if target[3] == "type"
                                      else target[3], ""))
                        found.extend(_classify(o) for o in target[1] if o)
                    elif target[0] == "ctor":
                        found.append(("built", (), (), target[-1], ""))
                    elif target[-1].rsplit(".", 1)[-1] in _MAP_TYPES:
                        found.extend(_as_map(
                            (), (), target[-1].rsplit(".", 1)[-1]))
            elif value[0] == "boundattr" and node.args and _literal(node.args[0]):
                found.extend(_attr_of_value(value[1], _literal(node.args[0]),
                                            bindings))
            elif value[0] == "fromkeys":
                found.extend(_fromkeys_values(value[1], node.args, bindings))
            elif value[0] == "lookup" and value[1] in ("vars", "globals",
                                                      "locals"):
                if value[1] == "vars" and node.args:
                    for v in _values(node.args[0], bindings):
                        if v[0] == "built":
                            found.extend(_as_map(v[1], v[2]))
                        elif v[-1]:
                            found.append(("mapping", v[-1],
                                          f"{v[-1]}.__dict__"))
                else:
                    found.append(("mapping", "", "__builtins__"))
            elif value[0] == "lookup" and value[1] == "type" \
                    and len(node.args) == 1:
                classes = [c for v in _values(node.args[0], bindings)
                           for c in _class_of(v)]
                if _literal_class(node.args[0]):
                    classes.append(_classify(_literal_class(node.args[0])))
                found.extend(classes or [_classify(f"{c}.__class__")
                                         for c in _chains(node.args[0],
                                                          bindings)])
            elif value[0] == "lookup" and value[1] == "super" and node.args:
                # super(D, self) reads D's bases, which D's kind carries.
                found.extend(_values(node.args[0], bindings))
            elif value[0] == "lookup" and value[1].startswith("itertools."):
                exprs = list(node.args[:2]) + [e for a in node.args[:1]
                                               for _m, _o, es, _x in
                                               _sequences(a, bindings)
                                               for e in es]
                found.extend(v for e in exprs
                             for v in _values(e, bindings)
                             if v[0] in ("mapping", "builtmap", "view"))
            elif value[0] == "lookup" and (value[1] == "getattr"
                                            or value[1].startswith("object.")) \
                    and len(node.args) >= 2 and _literal(node.args[1]):
                # A literal lookup is the dotted attribute (R11).
                found.extend(_values(_synthetic_attr(
                    node.args[0], _literal(node.args[1])), bindings))
            elif value[0] == "lookup" and value[1].startswith("dict.") \
                    and node.args:
                # An unbound twin is the bound method (R11).
                found.extend(_call_values(ast.Call(
                    func=_synthetic_attr(node.args[0], value[1][5:]),
                    args=list(node.args[1:]), keywords=node.keywords),
                    bindings))
            elif value[0] == "lookup" and value[1] == "operator.getitem" \
                    and len(node.args) >= 2:
                found.extend(_call_values(ast.Subscript(
                    value=node.args[0], slice=node.args[1],
                    ctx=ast.Load()), bindings))
            elif value[0] == "lookup" and value[1] in ("operator.or_",
                                                        "operator.ior"):
                found.extend(_combine_maps(list(node.args[:2]), bindings))
            elif value[0] == "built":
                # Instantiating a built class; an instance's class is it.
                found.append(("built", value[1], value[2],
                              "instance" if value[3] == "type" else value[3],
                              ""))
                found.extend(_classify(o) for o in value[1] if o)
            elif value[0] == "builtmethod":
                found.extend(_map_method_values(value[1], value[2], value[3],
                                                value[4], node.args, bindings))
            elif value[0] == "mapmethod":
                found.extend(_map_method_values(value[1], (value[2],), (),
                                                "", node.args, bindings))
            elif value[0] == "sequence" and value[1] == "zip":
                found.extend(_paired_kind(node.args, bindings))
                literal = [e for entries in _mappings(
                    ast.Call(func=node.func, args=node.args,
                             keywords=[]), bindings) for e in entries]
                if literal:
                    found.extend(_as_map((), literal))
            elif value[0] == "sequence" and value[1] in (
                    "tuple", "list", "set", "frozenset", "iter",
                    "reversed", "sorted", "filter") and node.args:
                # list(ns.items()), set(pairs), tuple(d.keys()): the
                # mapping or view, reconstructed, is still that (R10/R11).
                source = node.args[1] if value[1] == "filter" \
                    and len(node.args) > 1 else node.args[0]
                found.extend(v for v in _values(source, bindings)
                             if v[0] in ("mapping", "builtmap", "view"))
            elif value[0] == "factory":
                found.append(("getter", value[1], tuple(node.args),
                              tuple((kw.arg, kw.value)
                                    for kw in node.keywords), ""))
            elif value[0] == "getter" and node.args:
                # A stored getter applied is the node it spells (R11):
                # attrgetter an attribute, itemgetter a subscript, a
                # methodcaller the method call with its own arguments.
                names = [_literal(a) for a in value[2]]
                if value[1] == "methodcaller" and names and names[0]:
                    found.extend(_call_values(ast.Call(
                        func=_synthetic_attr(node.args[0], names[0]),
                        args=list(value[2][1:]),
                        keywords=[ast.keyword(arg=k, value=e)
                                  for k, e in value[3]]), bindings))
                elif value[1] == "attrgetter":
                    found.extend(v for name in names if name
                                 for v in _values(_synthetic_attr(
                                     node.args[0], name), bindings))
                elif value[1] == "itemgetter":
                    found.extend(v for a in value[2]
                                 for v in _call_values(ast.Subscript(
                                     value=node.args[0], slice=a,
                                     ctx=ast.Load()), bindings))
            elif leaf in _MAP_TYPES and value[0] == "chain":
                # dict(vars(os)), ChainMap(ns, {}), UserDict(o=os),
                # dict(**d), an empty twin: one mapping kind (R11).
                exprs = (node.args[1:] if leaf == "defaultdict"
                         else node.args) + [kw.value for kw in node.keywords
                                            if kw.arg is None]
                merged = _combine_maps(list(exprs), bindings, leaf)
                entries = [e for v in merged if v[0] == "builtmap"
                           for e in v[2]] + [(kw.arg, kw.value)
                                              for kw in node.keywords if kw.arg]
                found.extend(_as_map(
                    [o for v in merged if v[0] == "builtmap" for o in v[1]],
                    entries, leaf))
        found.extend(_constructed(node, bindings))
        # R10/R11: what a lookup can return besides the looked-up value
        # -- the default of get/pop/setdefault/getattr, bound (stored
        # included, since a plain mapping's method is a kind), unbound
        # or methodcaller spelled through the synthetic call above.
        defaults = []
        for value in _values(node.func, bindings):
            if value[0] in ("mapmethod", "builtmethod") and value[1] in (
                    "get", "pop", "setdefault"):
                defaults += node.args[1:2]
            elif value[0] == "lookup" and value[1] == "getattr":
                defaults += node.args[2:3]
        found.extend(v for e in defaults for v in _values(e, bindings))
        found.extend(_found_values(node, bindings))
    return list(dict.fromkeys(found))

def _found_values(node, bindings) -> list:
    found = []
    for receiver, name in _lookups(node, bindings):
        if name:
            found.extend(bindings.get(f".{name.rsplit('.', 1)[-1]}", ()))
        if name and receiver is not None:
            found.append(_classify(f"{receiver}.{name}" if receiver else name))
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
    values = _values(node, bindings)
    return list(dict.fromkeys(
        [v[-1] for v in values if v[-1]]
        + [o for v in values if v[0] in ("built", "builtmap")
           for o in v[1] if o]))


def _dotted(node) -> str:
    chains = _chains(node)
    return chains[0] if chains else _leaf(node)


def _lookups(node, bindings=None) -> list:
    """(receiver chain, '' for a namespace, or None if unseen, literal
    name) pairs a node looks up by string -- judged on the typed value
    of the callee, however it was bound (R6/R7), through the one call
    normaliser (R8).  A ``methodcaller`` is the method it calls with its
    literal arguments: ``methodcaller('get', 'system')(os.__dict__)``
    looks up ``system`` on ``os``, not ``get`` on a mapping."""
    bindings = bindings or {}
    if isinstance(node, ast.Subscript):
        values = _values(node.value, bindings)
        return [(v[1], _literal(node.slice)) for v in values
                if v[0] == "mapping"] + \
            [(o, _literal(node.slice)) for v in values
             if v[0] == "builtmap" for o in v[1]]   # entries read as values
    if isinstance(node, ast.Match):
        # A namespace mapping pattern is a literal lookup no tree walk
        # sees, like a class pattern's keyword attribute.
        return [pair for case in node.cases
                for _t, value in _match_pairs(case.pattern, node.subject,
                                              bindings)
                if isinstance(value, ast.Subscript)
                and not hasattr(value, "lineno")
                for pair in _lookups(value, bindings)]
    if not isinstance(node, ast.Call):
        return []
    found = []

    def chains(expr):
        return _chains(expr, bindings) or [None]

    def mappings(expr):
        return [v[1] for v in _values(expr, bindings) if v[0] == "mapping"]

    for node in _call_variants(node, bindings):
        args = node.args
        values = _values(node.func, bindings)
        if not values and _leaf(node.func) in ("__getattribute__",
                                               "__getattr__") and args:
            found.append((None, _literal(args[-1])))
        for value in values:
            kind = value[0]
            if kind == "factory":             # unapplied: the names alone
                found.extend((None, _literal(a)) for a in args)
            elif kind == "getter" and args:   # stored, now applied
                names = [_literal(a) for a in value[2]]
                if value[1] == "methodcaller" and names:
                    method, rest = names[0], names[1:]
                    if method in ("get", "pop", "setdefault",
                                  "__getitem__") and rest:
                        found.extend((r, rest[0])
                                     for r in mappings(args[0]) or [None])
                    elif method in ("__getattribute__", "__getattr__") \
                            and rest:
                        found.extend((r, rest[0]) for r in chains(args[0]))
                    elif method:
                        found.extend((r, method) for r in chains(args[0]))
                else:
                    receivers = mappings(args[0]) \
                        if value[1] == "itemgetter" else chains(args[0])
                    found.extend((r, n) for r in receivers or [None]
                                 for n in names)
            elif kind == "mapmethod" and value[1] in ("get", "pop",
                                                      "setdefault",
                                                      "__getitem__") and args:
                found.append((value[2], _literal(args[0])))
            elif kind == "builtmethod" and value[1] in (
                    "get", "pop", "setdefault", "__getitem__") and args:
                found.extend((o, _literal(args[0])) for o in value[2])
            elif kind == "boundattr" and args:
                held = value[1]
                receivers = list(_map_parts(held)[0]) \
                    if held[0] in ("mapping", "builtmap", "built") else \
                    [held[-1]] if held[-1] else [None]
                found.extend((r, _literal(args[0])) for r in receivers)
            elif kind == "attrmethod" and args:
                found.append((value[1], _literal(args[0])))
            elif kind == "lookup" and (value[1] == "getattr"
                                        or value[1].startswith("object.")) \
                    and len(args) >= 2:
                found.extend((r, _literal(args[1])) for r in chains(args[0]))
            elif kind == "lookup" and (value[1].startswith("dict.")
                                        or value[1] == "operator.getitem") \
                    and value[1] not in ("dict.copy", "dict.update",
                                         "dict.__setitem__", "dict.__ior__",
                                         "dict.__or__", "dict.__ror__",
                                         "dict.items", "dict.keys",
                                         "dict.values", "dict.new_child",
                                         "dict.__iter__", "dict.__reversed__") \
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


def _sequences(expr, bindings) -> list:
    """The one sequence normaliser (R8): every ``(matchable, ordered,
    elements, exact)`` alternative a literal sequence expression can
    be, or ``[]`` if it is not one.

    Through a walrus, either conditional/boolean branch, a literal star
    (an unknown starred segment keeps the known elements, inexactly),
    concatenation, repetition and set/dict merges, a dict's keys, and
    the sequence builtins by their bound kind (``tuple``/``list``/
    ``set``/``frozenset``/``iter``/``reversed``/``enumerate``/``zip``/
    ``sorted``/``filter``, aliased, stored, keyword or starred) and a
    literal ``.keys()``/``.__iter__()``.  Unpacking, loops,
    comprehensions, ``match``, write entries and call arguments all
    consume this; a sequence stored in a name is a container and stays
    the stated limit.
    """
    if isinstance(expr, (ast.NamedExpr, ast.Starred)):
        return _sequences(expr.value, bindings)
    if isinstance(expr, ast.IfExp):
        return _sequences(expr.body, bindings) + \
            _sequences(expr.orelse, bindings)
    if isinstance(expr, ast.BoolOp):
        return [a for v in expr.values for a in _sequences(v, bindings)]
    if isinstance(expr, (ast.Tuple, ast.List, ast.Set, ast.Dict)):
        parts = [(k, v) for k, v in zip(expr.keys, expr.values)] \
            if isinstance(expr, ast.Dict) else [(e, None) for e in expr.elts]
        variants = [(True, [], True)]
        for elt, value in parts:
            spread = value if isinstance(expr, ast.Dict) and elt is None \
                else elt.value if isinstance(elt, ast.Starred) else None
            options = [(o, list(e), x) for _m, o, e, x in
                       _sequences(spread, bindings)] or [(True, [], False)] \
                if spread is not None else [(True, [elt], True)]
            variants = [(o1 and o2, e1 + e2, x1 and x2)
                        for o1, e1, x1 in variants
                        for o2, e2, x2 in options][:32]
        matchable = isinstance(expr, (ast.Tuple, ast.List))
        return [(matchable, o and not isinstance(expr, ast.Set),
                 tuple(e), x) for o, e, x in variants]
    if isinstance(expr, ast.BinOp):
        if isinstance(expr.op, ast.Mult):
            for count, seq in ((expr.left, expr.right),
                               (expr.right, expr.left)):
                if isinstance(count, ast.Constant) \
                        and isinstance(count.value, int):
                    n = max(count.value, 0)
                    return [(m, o, e * min(n, 8), x and n <= 8)
                            for m, o, e, x in _sequences(seq, bindings)]
            return []
        left = _sequences(expr.left, bindings)
        right = _sequences(expr.right, bindings)
        if not left or not right:
            return []
        if isinstance(expr.op, ast.Add):
            return [(m1 and m2, o1 and o2, e1 + e2, x1 and x2)
                    for m1, o1, e1, x1 in left
                    for m2, o2, e2, x2 in right][:32]
        if isinstance(expr.op, ast.BitOr):    # set union / dict keys
            return [(False, o1 and o2, e1 + e2, x1 and x2)
                    for _m1, o1, e1, x1 in left
                    for _m2, o2, e2, x2 in right][:32]
        if isinstance(expr.op, (ast.Sub, ast.BitAnd, ast.BitXor)):
            return [(False, False, e1 + e2, False)
                    for _m1, _o1, e1, _x1 in left
                    for _m2, _o2, e2, _x2 in right][:32]
        return []
    if not isinstance(expr, ast.Call):
        return []
    found = []
    for call in _call_variants(expr, bindings):
        if isinstance(call.func, ast.Attribute) \
                and call.func.attr in ("keys", "__iter__") and not call.args:
            found.extend((False, o, e, x) for _m, o, e, x in
                         _sequences(call.func.value, bindings))
        if isinstance(call.func, ast.Attribute) and not call.args \
                and call.func.attr in ("keys", "values", "items", "__iter__"):
            # A literal-entry mapping's views are literal sequences, so
            # unpacking, loops and zip read them like any other (R11).
            entries = _entries(call.func.value, bindings)
            if entries and not any(v[0] == "mapping" for v in
                                   _values(call.func.value, bindings)):
                elts = tuple(ast.Constant(name) if call.func.attr in
                             ("keys", "__iter__") else expr
                             if call.func.attr == "values" else
                             ast.Tuple(elts=[ast.Constant(name), expr],
                                       ctx=ast.Load())
                             for name, expr in entries)
                found.append((False, True, elts, True))
        for value in _values(call.func, bindings):
            if value[0] != "sequence":
                continue
            name, args = value[1], call.args
            if name == "zip":
                variants = [(True, [], True)]
                for arg in args:
                    variants = [(o1 and o2, rows + [e], x1 and x2)
                                for o1, rows, x1 in variants
                                for _m, o2, e, x2 in
                                _sequences(arg, bindings)][:32]
                found.extend((False, o, tuple(
                    ast.Tuple(elts=list(row), ctx=ast.Load())
                    for row in zip(*seqs)), x)
                    for o, seqs, x in variants if seqs)
                continue
            source = args[1] if name == "filter" and len(args) > 1 else \
                args[0] if args else _keyword(call, "iterable")
            if source is None:
                if name in ("tuple", "list", "set", "frozenset"):
                    found.append((name in ("tuple", "list"), True, (), True))
                continue
            if name == "iter" and len(args) > 1:
                continue              # iter(callable, sentinel): no literal
            for _m, o, e, x in _sequences(source, bindings):
                if name in ("tuple", "list"):
                    found.append((True, o, e, x))
                elif name in ("set", "frozenset"):
                    found.append((False, False, e, x))
                elif name == "sorted":
                    found.append((True, len(e) < 2, e, x))
                elif name == "reversed":
                    found.append((False, o, e[::-1] if o else e, x))
                elif name == "enumerate":
                    found.append((False, o, tuple(
                        ast.Tuple(elts=[ast.Constant(0), one],
                                  ctx=ast.Load()) for one in e), x))
                elif name == "filter":
                    found.append((False, o, e, False))
                else:                 # iter
                    found.append((False, o, e, x))
    return list(dict.fromkeys(found))[:32]


def _mappings(expr, bindings) -> list:
    """The one literal-mapping normaliser (R8): every alternative list
    of ``(literal name, value expression)`` entries -- a dict literal
    with ``**``, a ``|`` merge, a mapping constructor, literal pairs or
    a ``zip``, wrapped in a walrus/conditional/boolean like a sequence.
    ``match`` mappings, ``**`` arguments and namespace writes share it;
    an ordinary dict stored in a name stays the container limit."""
    if isinstance(expr, ast.NamedExpr):
        return _mappings(expr.value, bindings)
    if isinstance(expr, ast.IfExp):
        return _mappings(expr.body, bindings) + \
            _mappings(expr.orelse, bindings)
    if isinstance(expr, ast.BoolOp):
        return [a for v in expr.values for a in _mappings(v, bindings)]
    if isinstance(expr, ast.Dict):
        variants = [[]]
        for key, value in zip(expr.keys, expr.values):
            options = _mappings(value, bindings) or [[]] if key is None \
                else [[(_literal(key), value)]] if _literal(key) else [[]]
            variants = [v + o for v in variants for o in options][:32]
        return variants
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.BitOr):
        left = _mappings(expr.left, bindings)
        right = _mappings(expr.right, bindings)
        return [a + b for a in left for b in right][:32] \
            if left and right else left or right
    if isinstance(expr, ast.Call):
        found = []
        for call in _call_variants(expr, bindings):
            if any(v[0] == "chain"
                   and v[-1].rsplit(".", 1)[-1] in _MAP_TYPES
                   for v in _values(call.func, bindings)):
                leaves = {v[-1].rsplit(".", 1)[-1]
                          for v in _values(call.func, bindings)}
                args = call.args[1:] if leaves == {"defaultdict"} \
                    else call.args
                variants = _mappings(args[0], bindings) or [[]] \
                    if args else [[]]
                extra = [(kw.arg, kw.value) for kw in call.keywords if kw.arg]
                found.extend(v + extra for v in variants)
        if found:
            return found
    found = []                        # literal pairs, zip included
    for _m, _o, elts, _x in _sequences(expr, bindings):
        entries = []
        for elt in elts:
            for _m2, _o2, pair, _x2 in _sequences(elt, bindings):
                if len(pair) == 2 and _literal(pair[0]):
                    entries.append((_literal(pair[0]), pair[1]))
                break
        if entries:
            found.append(entries)
    return found


def _entries(expr, bindings) -> list:
    found = [(name, value) for entries in _mappings(expr, bindings)
             for name, value in entries]
    if not isinstance(expr, ast.Dict):   # a dict literal is its own source
        found.extend(e for v in _values(expr, bindings)
                     if v[0] in ("builtmap", "built") for e in v[2])
    return list({(name, id(value)): (name, value)
                 for name, value in found}.values())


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


def _sequence_pairs(targets, alternative, starred, exact: bool) -> list:
    _matchable, ordered, elts, whole = alternative
    if ordered and whole:
        return _align(targets, list(elts), starred, exact=exact)
    # Unordered or inexact (a set, sorted, an unknown starred segment):
    # any plain target can take any known element, conservatively.
    return [(t, e) for t in targets if not starred(t) for e in elts]


def _match_pairs(pattern, subject, bindings) -> list:
    """``match`` captures: as/or, sequence (star included, through the
    one sequence normaliser; only a matchable sequence matches) and
    mapping (literal or a namespace mapping) of a literal subject, and
    a class pattern's keyword attributes (a computed subject's elements
    stay the container limit)."""
    if isinstance(pattern, ast.MatchAs):
        pairs = [(pattern.name, subject)] if pattern.name else []
        return pairs + (_match_pairs(pattern.pattern, subject, bindings)
                        if pattern.pattern else [])
    if isinstance(pattern, ast.MatchOr):
        return [p for one in pattern.patterns
                for p in _match_pairs(one, subject, bindings)]
    if isinstance(pattern, ast.MatchSequence):
        return [p for alternative in _sequences(subject, bindings)
                if alternative[0]
                for one, elt in _sequence_pairs(
                    pattern.patterns, alternative,
                    lambda t: isinstance(t, ast.MatchStar), exact=True)
                for p in _match_pairs(one, elt, bindings)]
    if isinstance(pattern, ast.MatchMapping):
        found = []
        for entries in _mappings(subject, bindings):
            known = dict(entries)
            found.extend(p for key, one in
                         zip(pattern.keys, pattern.patterns)
                         if _literal(key) in known
                         for p in _match_pairs(one, known[_literal(key)],
                                               bindings))
        if any(v[0] in ("mapping", "builtmap")
               for v in _values(subject, bindings)):
            found.extend(p for key, one in
                         zip(pattern.keys, pattern.patterns)
                         if _literal(key)
                         for p in _match_pairs(
                             one, ast.Subscript(
                                 value=subject,
                                 slice=ast.Constant(_literal(key)),
                                 ctx=ast.Load()), bindings))
        return found
    if isinstance(pattern, ast.MatchClass):
        return [p for attr, one in zip(pattern.kwd_attrs,
                                       pattern.kwd_patterns)
                for p in _match_pairs(one, ast.Attribute(
                    value=subject, attr=attr, ctx=ast.Load()), bindings)]
    return []


def _pattern_attributes(tree, bindings) -> list:
    """(match node, synthetic attribute) for class-pattern keywords:
    ``case object(stats=s)`` reads ``subject.stats``, an attribute no
    tree walk sees, so each gate judges it by its attribute criterion."""
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Match):
            for case in node.cases:
                found.extend((node, value) for _t, value in
                             _match_pairs(case.pattern, node.subject,
                                          bindings)
                             if isinstance(value, ast.Attribute)
                             and not hasattr(value, "lineno"))
    return found


def _subscript(space, name):
    return ast.Subscript(value=space, slice=ast.Constant(name),
                         ctx=ast.Store())


def _update_entries(args, keywords, bindings) -> list:
    entries = [(kw.arg, kw.value) for kw in keywords if kw.arg]
    return entries + (_entries(args[0], bindings) if args else [])


def _merge_exprs(args, keywords) -> list:
    """Every whole mapping one merge call carries (R9): the positional
    argument and each residual ``**`` the call normaliser kept, so no
    consumer judges one spelling of a merge and not the other."""
    return list(args[:1]) + [kw.value for kw in keywords
                             if kw.arg is None]


def _merge_pairs(receiver, arg, bindings) -> list:
    """Merging a whole namespace mapping (R8): into a namespace it binds
    that namespace's names (``"."``/``""`` markers), into a plain name
    or attribute that target is the namespace (``d.update(os.__dict__)``
    is ``os.__dict__`` for every later lookup)."""
    if not any(v[0] in ("mapping", "builtmap")
               for v in _values(arg, bindings)):
        return []
    spaces = [v for v in _values(receiver, bindings) if v[0] == "mapping"]
    if spaces:
        return [("" if not v[1] else ".", arg) for v in spaces]
    if isinstance(receiver, ast.NamedExpr):   # (d := {}).update(**ns)
        receiver = receiver.target
    return [(receiver, arg)] if isinstance(receiver,
                                           (ast.Name, ast.Attribute)) else []


def _write_pairs(node, bindings) -> list:
    """Namespace writes spelled as calls, as the subscript/attribute
    binding they are: ``setattr``, ``__setattr__``, ``setitem`` and a
    namespace ``update``/``setdefault`` (the subscript target is dropped
    later unless its receiver is a namespace mapping)."""
    leaf, args = _leaf(node.func), node.args
    receiver = node.func.value if isinstance(node.func, ast.Attribute) \
        else None
    if leaf in ("setattr", "__setattr__"):
        if len(args) >= 3 and _literal(args[1]):
            return [(f".{_literal(args[1])}", args[2])]
        if leaf == "__setattr__" and len(args) == 2 and _literal(args[0]):
            return [(f".{_literal(args[0])}", args[1])]
    if leaf in ("setitem", "__setitem__"):
        if len(args) >= 3 and _literal(args[1]):
            return [(_subscript(args[0], _literal(args[1])), args[2])]
        if receiver is not None and len(args) == 2 and _literal(args[0]):
            return [(_subscript(receiver, _literal(args[0])), args[1])]
    if leaf == "setdefault":
        if receiver is not None and len(args) >= 2 and _literal(args[0]) \
                and _leaf(receiver) not in _MAP_TYPES:
            return [(_subscript(receiver, _literal(args[0])), args[1])]
        if len(args) >= 3 and _literal(args[1]):
            return [(_subscript(args[0], _literal(args[1])), args[2])]
    if leaf in ("update", "__ior__") and receiver is not None:
        return [(_subscript(receiver, name), expr)
                for name, expr in _update_entries(args, node.keywords,
                                                  bindings)] + \
            [pair for expr in _merge_exprs(args, node.keywords)
             for pair in _merge_pairs(receiver, expr, bindings)]
    return []


def _call_writes(node, bindings) -> list:
    """Writes one call makes, by the typed value of the callee (R7/R8):
    a stored ``setattr``/``setitem``/bound namespace ``update``, an
    unbound mapping twin and a ``methodcaller`` write like the inline
    spelling, through the one call normaliser."""
    found = []
    for node in _call_variants(node, bindings):
        args = node.args
        found.extend(_write_pairs(node, bindings))
        # R10: constructor entries write the attribute namespace, like
        # a literal setattr (SimpleNamespace(o=os), type(..., {'o': os})).
        found.extend((f".{name}", expr) for v in _constructed(node, bindings)
                     if v[0] == "built" for name, expr in v[2])
        for value in _values(node.func, bindings):
            if value[0] == "writer" and value[1] == "setattr" \
                    and len(args) >= 3 and _literal(args[1]):
                found.append((f".{_literal(args[1])}", args[2]))
            elif value[0] == "writer" and value[1] == "bound_setattr" \
                    and len(args) == 2 and _literal(args[0]):
                found.append((f".{_literal(args[0])}", args[1]))
            elif value[0] == "writer" and value[1] == "setitem" \
                    and len(args) >= 3 and _literal(args[1]):
                found.append((_subscript(args[0], _literal(args[1])),
                              args[2]))
            elif value[0] == "mapmethod" and value[1] in (
                    "update", "__ior__", "setdefault", "__setitem__"):
                entries = _update_entries(args, node.keywords, bindings) \
                    if value[1] in ("update", "__ior__") else \
                    [(_literal(args[0]), args[1])] if len(args) >= 2 \
                    and _literal(args[0]) else []
                found.extend(((f".{name}" if value[2] else name), expr)
                             for name, expr in entries)
                if value[1] in ("update", "__ior__"):
                    found.extend(("" if not value[2] else ".", expr)
                                 for expr in _merge_exprs(args, node.keywords)
                                 if any(v[0] in ("mapping", "builtmap")
                                        for v in _values(expr, bindings)))
            elif value[0] == "builtmethod" and value[1] in (
                    "update", "__ior__", "setdefault", "__setitem__"):
                entries = _update_entries(args, node.keywords, bindings) \
                    if value[1] in ("update", "__ior__") else \
                    [(_literal(args[0]), args[1])] if len(args) >= 2 \
                    and _literal(args[0]) else []
                found.extend((f".{name}", expr) for name, expr in entries)
                if value[5] and entries:
                    found.append((value[5], ast.Dict(
                        keys=[ast.Constant(name) for name, _e in entries],
                        values=[e for _n, e in entries])))
                if value[5] and value[1] in ("update", "__ior__"):
                    found.extend((value[5], expr)
                                 for expr in _merge_exprs(args, node.keywords)
                                 if any(v[0] in ("mapping", "builtmap")
                                        for v in _values(expr, bindings)))
                if value[1] in ("update", "__ior__"):
                    found.extend((".", expr)
                                 for expr in _merge_exprs(args, node.keywords)
                                 if any(v[0] in ("mapping", "builtmap")
                                        for v in _values(expr, bindings)))
            elif value[0] == "lookup" and value[1] in (
                    "dict.update", "dict.__ior__", "operator.ior",
                    "dict.setdefault", "dict.__setitem__") and args:
                merging = value[1] not in ("dict.setdefault",
                                           "dict.__setitem__")
                entries = _update_entries(args[1:], node.keywords, bindings) \
                    if merging else \
                    [(_literal(args[1]), args[2])] if len(args) >= 3 \
                    and _literal(args[1]) else []
                found.extend((_subscript(args[0], name), expr)
                             for name, expr in entries)
                if merging:
                    found.extend(pair for expr in _merge_exprs(
                        args[1:], node.keywords)
                        for pair in _merge_pairs(args[0], expr, bindings))
            elif value[0] == "getter" and value[1] == "methodcaller" \
                    and value[2] and args:
                method, rest = _literal(value[2][0]), list(value[2][1:])
                if method in ("update", "__ior__"):
                    entries = (_entries(rest[0], bindings) if rest else []) \
                        + [(k, e) for k, e in value[3] if k]
                    found.extend((_subscript(args[0], name), expr)
                                 for name, expr in entries)
                    found.extend(pair for expr in list(rest[:1]) + [
                        e for k, e in value[3] if k is None]
                        for pair in _merge_pairs(args[0], expr, bindings))
                elif method in ("__setitem__", "setdefault") \
                        and len(rest) >= 2 and _literal(rest[0]):
                    found.append((_subscript(args[0], _literal(rest[0])),
                                  rest[1]))
                elif method == "__setattr__" and len(rest) >= 2 \
                        and _literal(rest[0]):
                    found.append((f".{_literal(rest[0])}", rest[1]))
    return found


def _collect(tree):
    """(binding pairs, import nodes), scope-aware (R7).

    A task is ``(kind, target, value, mirror)`` -- bind, iter, match,
    with, augmented or call -- resolved inside the fixpoint (R8), since
    an aliased builtin or stored writer is only known once bindings
    are; ``mirror`` is None outside a
    class body and the class body's ``global``/``nonlocal`` names inside
    one, meaning every other bare name bound there is also a class
    attribute.  Module, function and class bodies collect the same
    forms; a nested function, lambda or comprehension is its own scope,
    while defaults, decorators, bases and annotations are evaluated in
    the containing one.
    """
    pairs, imports, classes = [], [], []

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
        pairs.extend(("bind", a.arg, d, None) for a, d in zip(
            positional[len(positional) - len(args.defaults):],
            args.defaults))
        pairs.extend(("bind", a.arg, d, None) for a, d in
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
            # R11: a class statement binds its name to its bases' kinds
            # beside an empty class; self/cls and the __class__ cell of
            # its methods are that class, and super() its bases.
            pairs.append(("class", node, node, mirror))
            pairs.append(("bind", "__class__",
                          ast.Name(id=node.name, ctx=ast.Load()), None))
            for stmt in node.body:
                fn = stmt if isinstance(stmt, (ast.FunctionDef,
                                               ast.AsyncFunctionDef)) else \
                    stmt.value if isinstance(stmt, ast.Assign) and \
                    isinstance(stmt.value, ast.Lambda) else None
                if fn is not None and not any(
                        _leaf(d) == "staticmethod"
                        for d in getattr(fn, "decorator_list", ())):
                    args = fn.args.posonlyargs + fn.args.args
                    if args:
                        pairs.append(("bind", args[0].arg,
                                      ast.Name(id=node.name, ctx=ast.Load()),
                                      None))
            classes.append(node)
            for stmt in node.body:
                visit(stmt, declared(node.body))
            classes.pop()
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
                pairs.append(("iter", gen.target, gen.iter, None))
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
            pairs.extend(("bind", t, node.value, mirror)
                         for t in node.targets)
        elif isinstance(node, ast.AugAssign):
            pairs.append(("aug", node, node.value, mirror))
        elif isinstance(node, (ast.AnnAssign, ast.NamedExpr)) \
                and node.value is not None:
            pairs.append(("bind", node.target, node.value, mirror))
        elif isinstance(node, ast.Match):
            pairs.extend(("match", case.pattern, node.subject, mirror)
                         for case in node.cases)
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            pairs.append(("iter", node.target, node.iter, mirror))
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            pairs.extend(("with", item.optional_vars, item.context_expr,
                          mirror) for item in node.items
                         if item.optional_vars is not None)
        elif type(node).__name__ == "TypeAlias":
            pairs.append(("bind", ast.Attribute(
                value=node.name, attr="__value__", ctx=ast.Store()),
                node.value, None))
        elif isinstance(node, ast.Call):
            pairs.append(("call", node, node, None))  # writes, typed
            if isinstance(node.func, ast.Name) and node.func.id == "super" \
                    and not node.args and classes:
                pairs.append(("bases", f" super:{id(node)}", classes[-1], None))
        for child in ast.iter_child_nodes(node):
            visit(child, mirror)

    visit(tree, None)
    # Only a call that can be a writer enters the fixpoint: a syntactic
    # write, a bound name/attribute (a stored writer), or operator.call.
    bound = set()
    for _kind, target, _v, mirror in pairs:
        for node in ast.walk(target) if isinstance(target, ast.AST) \
                and not isinstance(target, ast.Call) else ():
            if isinstance(node, ast.Name):
                bound.add(node.id)
                if mirror is not None:
                    bound.add(f".{node.id}")
            elif isinstance(node, ast.Attribute):
                bound.add(f".{node.attr}")
            elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name:
                bound.add(node.name)
            elif isinstance(node, ast.MatchMapping) and node.rest:
                bound.add(node.rest)
        if isinstance(target, ast.Call):   # a literal write can store one
            bound.update(f".{n.value}" for n in ast.walk(target)
                         if isinstance(n, ast.Constant)
                         and isinstance(n.value, str))
        if isinstance(target, str):
            bound.add(target)
            if mirror is not None:
                bound.add(f".{target}")
    for node, _mirror in imports:
        bound.update(a.asname or a.name.split(".")[0] for a in node.names)

    def candidate(node):
        if _write_pairs(node, {}) or _leaf(node.func) in (
                "call", "setattr", "setitem", "update", "setdefault",
                "__setitem__", "__setattr__", "__ior__", "ior",
                "__call__", "SimpleNamespace", "Namespace", "type",
                "__class__", "ABCMeta"):
            return True
        if isinstance(node.func, ast.Name):
            return node.func.id in bound
        if isinstance(node.func, ast.Attribute):
            return f".{node.func.attr}" in bound
        return True

    return [pair for pair in pairs if pair[0] != "call"
            or candidate(pair[1])], imports


def _add(bindings: dict, name: str, values, mirror=None) -> bool:
    names = [name] + ([f".{name}"] if mirror is not None
                      and name not in mirror
                      and name and not name.startswith(".") else [])
    changed = False
    for one in names:
        merged = tuple(dict.fromkeys(bindings.get(one, ()) + tuple(values)))
        if values and merged != bindings.get(one):
            bindings[one] = merged
            changed = True
    return changed


def _propagate_aliases(bindings: dict, pairs: list) -> dict:
    def flatten(target, value):
        if isinstance(target, str):
            if target == ".__dict__":   # direct namespace assignment
                yield from ((f".{name}", expr)
                            for name, expr in _entries(value, bindings))
                if any(v[0] in ("mapping", "builtmap")
                       for v in _values(value, bindings)):
                    yield ".", value
            yield target, value
        elif isinstance(target, (ast.Tuple, ast.List)):
            for alternative in _sequences(value, bindings):
                for t, v in _sequence_pairs(
                        target.elts, alternative,
                        lambda x: isinstance(x, ast.Starred), exact=False):
                    yield from flatten(t, v)
        elif isinstance(target, ast.Name):
            yield target.id, value
        elif isinstance(target, ast.Attribute):
            yield from flatten(f".{target.attr}", value)
        elif isinstance(target, ast.Subscript) and _literal(target.slice):
            for space in _values(target.value, bindings):
                if space[0] == "mapping":     # vars(c)['o'] / globals()['o']
                    yield (_literal(target.slice) if not space[1]
                           else f".{_literal(target.slice)}"), value
                elif space[0] in ("builtmap", "chain") and isinstance(
                        target.value, (ast.Name, ast.Attribute)):
                    # d['o'] = os: the dict holds that entry (R11).
                    held = ast.Dict(
                        keys=[ast.Constant(_literal(target.slice))],
                        values=[value])
                    yield (target.value.id if isinstance(target.value, ast.Name)
                           else f".{target.value.attr}"), held

    def resolve(kind, target, value):
        """One collected task, through the one normaliser of its kind."""
        if kind in ("class", "bases"):
            name = target.name if kind == "class" else target
            if kind == "class":
                yield name, ast.Call(
                    func=ast.Name(id="type", ctx=ast.Load()),
                    args=[ast.Constant(name),
                          ast.Tuple(elts=[], ctx=ast.Load()),
                          ast.Dict(keys=[], values=[])], keywords=[])
            for base in value.bases:
                elts = [e for _m, _o, es, _x in
                        _sequences(base.value, bindings) for e in es] \
                    if isinstance(base, ast.Starred) else [base]
                for elt in elts:
                    yield name, elt
        elif kind == "iter":
            for _m, _o, elts, _x in _sequences(value, bindings):
                for elt in elts:
                    yield from flatten(target, elt)
        elif kind == "match":
            for t, v in _match_pairs(target, value, bindings):
                yield from flatten(t, v)
        elif kind == "with":
            for expr in _context_values(value, bindings):
                yield from flatten(target, expr)
        elif kind == "call":
            for t, v in _call_writes(target, bindings):
                yield from flatten(t, v)
        elif kind == "aug":
            yield from flatten(target.target, value)
            if isinstance(target.op, ast.BitOr):
                # d |= {...} on a stored namespace writes like update;
                # a __dict__ target already wrote its entries above.
                for space in _values(target.target, bindings):
                    if space[0] == "mapping":
                        yield from (((f".{name}" if space[1] else name), e)
                                    for name, e in _entries(value, bindings))
                        if any(v[0] in ("mapping", "builtmap")
                               for v in _values(value, bindings)):
                            yield ("" if not space[1] else "."), value
        else:
            yield from flatten(target, value)

    for name in _LOOKUP_BUILTINS + _BANNED_BUILTINS + _SEQUENCE_BUILTINS \
            + ("object", "dict", "type", "setattr", "super"):
        bindings.setdefault(name, (_classify(name),))
    for _ in range(len(pairs) + 2):
        changed = False
        for kind, target, value, mirror in pairs:
            for name, expr in resolve(kind, target, value):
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

    for match_node, attr in _pattern_attributes(tree, bindings):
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
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            # R10: a bare name a namespace merge bound is that chain,
            # judged like the dotted reference.
            resolved = _chains(node, bindings)
            if any(_dangerous(r) for r in resolved):
                problems.append(f"{filename}:{node.lineno}: process spawning "
                                f"or old-stack reference {resolved} "
                                "in the new chain")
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
            for call in _call_variants(node, bindings):
                dotted = _dotted(call.func)
                resolved = _chains(call.func, bindings)
                if dotted.rsplit(".", 1)[-1] in _BANNED_CALLS or any(
                        r.rsplit(".", 1)[-1] in _BANNED_CALLS
                        for r in resolved):
                    problems.append(f"{filename}:{node.lineno}: dynamic "
                                    f"loading {dotted}")
                if any(_dangerous(r) or r.split(".")[0] in _BANNED_MODULES
                       for r in resolved):
                    problems.append(f"{filename}:{node.lineno}: process "
                                    f"spawning {resolved} in the new chain")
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
    classified = NEW_CHAIN | GATED_NEW | FROZEN_OLD | set(MECHANISM_PROBE_ISOLATED)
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
