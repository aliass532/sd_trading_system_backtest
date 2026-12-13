#!/usr/bin/env python3
"""SG-03: backtest new-chain profile allowlist.

Every file under ``scripts/`` is classified: gate, driver, isolated
mechanism probe, frozen old stack, or the legacy spelling parser
(advisory, retained, not load-bearing).  Only gate/driver are clean
code and only they are allowlist-scanned; frozen is not deleted and a
missing frozen file is red, the probe keeps its isolation markers, and
an unclassified script of any extension is red.  The driver profile
has no statistics, process, network or old-stack surface and no API
for bare numbers.  Threat model: our own drift, not an adversary who
can edit the gate.  Usage: python -I scripts/clean_chain_gate.py --check .
"""
from __future__ import annotations

import argparse
import ast
import json
import sys
from pathlib import Path

PROFILE_ROOTS = {
    "gate-static": {"__future__", "argparse", "ast", "hashlib", "json",
                    "pathlib", "re", "sys"},
    "driver": {"__future__", "hashlib", "json", "pathlib", "re"},
    "legacy-advisory": set(), "probe": set(), "frozen": set(),
}
PROBE_MARKERS = ("mechanism_only_local_validation",
                 "INVALID for this stack and deliberately not produced")
BANNED_NAMES = {"eval", "exec", "compile", "__import__", "globals",
                "locals", "vars", "dir", "open", "input", "breakpoint",
                "setattr", "delattr", "__builtins__", "memoryview"}
BUILTIN_BASES = {"ValueError", "RuntimeError", "TypeError", "KeyError",
                 "Exception", "object"}
BUILTIN_DECORATORS = {"property", "classmethod", "staticmethod"}
BUILTIN_CLASSES = BUILTIN_BASES | BUILTIN_DECORATORS | {
    "bool", "bytes", "bytearray", "complex", "dict", "float",
    "frozenset", "int", "list", "range", "set", "slice", "str",
    "tuple", "type"}


def _load_registry(path):
    def no_duplicates(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError(f"duplicate registry key {key!r}")
            out[key] = value
        return out
    return json.loads(Path(path).read_text(encoding="utf-8"),
                      object_pairs_hook=no_duplicates)


def _module_of(path):
    module = path[:-3].replace("/", ".")
    return module[:-9] if module.endswith(".__init__") else module


def _resolve(node, path):
    """Absolute module name for an ImportFrom in ``path``."""
    if not node.level:
        return node.module or ""
    package = _module_of(path).split(".")
    if not path.endswith("__init__.py"):
        package = package[:-1]
    base = package[:len(package) - node.level + 1]
    return ".".join(base + ([node.module] if node.module else []))


def _imports_of(tree, path):
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node, {"module": alias.name,
                                     "binding": alias.asname
                                     or alias.name.split(".")[0]}))
        elif isinstance(node, ast.ImportFrom):
            found.append((node, {
                "module": _resolve(node, path),
                "symbols": {a.name: a.asname or a.name for a in node.names}}))
    return found


def _scopes(tree):
    """Qualname of the enclosing scope for every node (exemptions are
    bound to the place they were registered, not to a text shape that
    can be copied into a new open-ended helper)."""
    scopes = {}

    def visit(node, scope):
        scopes[id(node)] = scope
        for child in ast.iter_child_nodes(node):
            inner = scope
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef,
                                  ast.ClassDef)):
                inner = child.name if scope == "<module>" \
                    else scope + "." + child.name
            visit(child, inner)

    visit(tree, "<module>")
    return scopes


def _own_instance(tree):
    """SG-R3/R4/R5: which ``self.<attr>`` mutations are a real instance's.

    The name ``self`` proves nothing: a plain function can name a
    parameter ``self`` and be handed ``Path``, and a method can rebind
    ``self`` to an object handed to it.  A mutation is the instance's
    own only when it sits in a function defined directly in a class
    body whose first positional parameter is ``self`` with no default,
    undecorated except the true builtin ``property`` (a staticmethod/
    classmethod or a local decorator does not bind an instance, and
    SG-R4: the decorator's identity is not its spelling either -- a
    ``property`` bound anywhere in a scope visible to the class, by
    definition, assignment, import, parameter or any other binding,
    is a local decorator, not the builtin), and ``self`` is never
    rebound, deleted, shadowed or captured anywhere in that body --
    assignment, walrus, loop/with/except/match target, unpacking,
    nested parameter or definition, import alias, global/nonlocal.
    Nested closures keep the instance; a nested class is its own scope
    and is judged on its own methods.  SG-R5 (user ruling A, conservative
    discipline): there is no effective-method, override or MRO model
    here at all.  Taking any attribute off a class name is default-deny
    in ``check_source`` unless that exact place is registered, so
    inheritance, conditional or deleted bindings, descriptor identity
    and same-named classes in other scopes are never decided -- they
    are red.  This binds the mutation syntax to a real method scope;
    it is not a sandbox against dynamic function-object invocation or
    class aliases (declared residual).
    """

    def bound(nodes):
        """Names bound in these statements' own scope, plus the names
        declared global/nonlocal there.  A nested definition binds its
        name (its decorators/defaults/bases are evaluated here); its
        body is another scope.  A walrus in a comprehension binds the
        containing scope, the comprehension's targets do not."""
        found, declared, stack = set(), set(), list(nodes)
        while stack:
            node = stack.pop()
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                                 ast.ClassDef)):
                found.add(node.name)
                stack.extend(node.decorator_list)
                if isinstance(node, ast.ClassDef):
                    stack.extend(node.bases + node.keywords)
                else:
                    stack.extend(node.args.defaults)
                    stack.extend(d for d in node.args.kw_defaults if d)
                continue
            if isinstance(node, ast.Lambda):
                stack.extend(node.args.defaults)
                stack.extend(d for d in node.args.kw_defaults if d)
                continue
            if isinstance(node, (ast.ListComp, ast.SetComp, ast.DictComp,
                                 ast.GeneratorExp)):
                found.update(sub.target.id for sub in ast.walk(node)
                             if isinstance(sub, ast.NamedExpr)
                             and isinstance(sub.target, ast.Name))
                continue
            if isinstance(node, ast.Name) \
                    and isinstance(node.ctx, (ast.Store, ast.Del)):
                found.add(node.id)
            elif isinstance(node, ast.ExceptHandler) and node.name:
                found.add(node.name)
            elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name:
                found.add(node.name)
            elif isinstance(node, ast.MatchMapping) and node.rest:
                found.add(node.rest)
            elif isinstance(node, ast.alias):
                found.add(node.asname or node.name.split(".")[0])
            elif isinstance(node, (ast.Global, ast.Nonlocal)):
                declared.update(node.names)
            stack.extend(ast.iter_child_nodes(node))
        return found, declared

    module, _ = bound(tree.body)
    # A function or class body that assigns a declared global binds
    # the module name, whenever it runs; the builtin is gone for the
    # whole file (SG-R5: class bodies count too, and a declared
    # nonlocal is treated the same way rather than decided).
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef,
                           ast.ClassDef)):
            names, declared = bound(fn.body)
            module |= names & declared
    classes = []          # (class, names visible to its body)

    def visit(node, lexical):
        if isinstance(node, ast.ClassDef):
            # The class body sees the module, enclosing functions and
            # itself -- never an enclosing class body.
            classes.append((node, lexical | bound(node.body)[0]))
            for child in node.body:
                visit(child, lexical)
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            params = node.args.posonlyargs + node.args.args \
                + node.args.kwonlyargs
            if node.args.vararg:
                params.append(node.args.vararg)
            if node.args.kwarg:
                params.append(node.args.kwarg)
            names, declared = bound(node.body)
            lexical = lexical | {p.arg for p in params} | (names - declared)
        for child in ast.iter_child_nodes(node):
            visit(child, lexical)

    visit(tree, module)
    allowed = set()
    for cls, visible in classes:
        for fn in cls.body:
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            params = fn.args.posonlyargs + fn.args.args
            if not params or params[0].arg != "self" \
                    or len(fn.args.defaults) >= len(params) \
                    or any(not isinstance(d, ast.Name) or d.id != "property"
                           or "property" in visible
                           for d in fn.decorator_list):
                continue
            nodes, stack = [], list(fn.body)
            while stack:
                node = stack.pop()
                nodes.append(node)
                if not isinstance(node, ast.ClassDef):
                    stack.extend(ast.iter_child_nodes(node))
            rebound = False
            for node in nodes:
                if isinstance(node, ast.Name) and node.id == "self" \
                        and isinstance(node.ctx, (ast.Store, ast.Del)):
                    rebound = True
                elif isinstance(node, ast.arg) and node.arg == "self":
                    rebound = True
                elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                                       ast.ClassDef)) and node.name == "self":
                    rebound = True
                elif isinstance(node, ast.ExceptHandler) \
                        and node.name == "self":
                    rebound = True
                elif isinstance(node, (ast.Global, ast.Nonlocal)) \
                        and "self" in node.names:
                    rebound = True
                elif isinstance(node, (ast.MatchAs, ast.MatchStar)) \
                        and node.name == "self":
                    rebound = True
                elif isinstance(node, ast.MatchMapping) \
                        and node.rest == "self":
                    rebound = True
                elif isinstance(node, ast.alias) and (
                        node.asname or node.name.split(".")[0]) == "self":
                    rebound = True
            if rebound:
                continue
            allowed.update(
                id(n) for n in nodes if isinstance(n, ast.Attribute)
                and isinstance(n.ctx, (ast.Store, ast.Del))
                and isinstance(n.value, ast.Name) and n.value.id == "self")
    return allowed

def check_source(source, *, path, entry):
    problems = []

    def flag(node, text):
        problems.append(f"{path}:{getattr(node, 'lineno', 0)}: {text}")

    tree = ast.parse(source, filename=path)
    profile = entry["profile"]
    approved = entry.get("imports", [])
    scopes = _scopes(tree)
    # SG-R2: an exemption is (shape, scope, count).  The same text in a
    # new function, or one occurrence more than registered, is not the
    # registered place and stays refused.
    allowance = {(e["shape"], e.get("scope")): e.get("count", 0)
                 for e in entry.get("exemptions", [])}
    exempt_ids = set()
    candidates = sorted(
        (n for n in ast.walk(tree) if isinstance(n, (ast.Call, ast.Attribute))),
        key=lambda n: (n.lineno, n.col_offset))
    for node in candidates:
        key = (ast.unparse(node), scopes[id(node)])
        if allowance.get(key, 0) > 0:
            allowance[key] -= 1
            exempt_ids.add(id(node))
    modules, symbols, external_symbols = {}, {}, {}
    for node, found in _imports_of(tree, path):
        if "*" in found.get("symbols", {}):
            flag(node, "star import")
            continue
        if found not in approved:
            flag(node, f"import not in the {profile} allowlist: {found}")
            continue
        if "binding" in found:
            modules[found["binding"]] = found["module"]
        else:
            for symbol, binding in found["symbols"].items():
                symbols[binding] = (found["module"], symbol)
                if not found["module"].startswith(("research", "tools")):
                    external_symbols[binding] = (found["module"], symbol)
    bindings = set(modules) | set(symbols)
    own_mutations = _own_instance(tree)
    local_classes = {n.name for n in ast.walk(tree)
                      if isinstance(n, ast.ClassDef)}
    local_functions = {n.name for n in ast.walk(tree)
                       if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    # SG-R5 (user ruling A): an attribute taken off a class name -- a
    # local class in any scope, an imported symbol, or a builtin class
    # -- is default-deny.  No MRO, override, conditional-binding or
    # descriptor winner is computed; uncertain is red.  The only
    # allowance is a registry entry for this file binding the exact
    # shape, scope and count (no wildcard, class or file exemption),
    # consumed once per registered occurrence like exemptions above.
    class_names = local_classes | set(symbols) | BUILTIN_CLASSES
    registered = entry.get("class_accesses", [])
    if not isinstance(registered, list):
        flag(tree, "class_accesses is not a list of exact registrations")
        registered = []
    class_allowance = {}
    for access in registered:
        shape = access.get("shape") if isinstance(access, dict) else None
        parts = shape.split(".") if isinstance(shape, str) else []
        if not isinstance(access, dict) \
                or set(access) != {"shape", "reason", "scope", "count"} \
                or len(parts) != 2 \
                or not all(part.isidentifier() for part in parts) \
                or not isinstance(access.get("reason"), str) \
                or not access["reason"] \
                or not isinstance(access.get("scope"), str) \
                or not access["scope"] \
                or type(access.get("count")) is not int \
                or access["count"] < 1:
            flag(tree, f"broad or malformed class access registration "
                       f"{access!r} (exact shape/scope/count/reason only)")
            continue
        key = (shape, access["scope"])
        if key in class_allowance:
            flag(tree, f"duplicate class access registration {key!r}")
            continue
        class_allowance[key] = access["count"]
    class_access_ids = set()
    for node in candidates:
        if isinstance(node, ast.Attribute) \
                and isinstance(node.ctx, ast.Load) \
                and isinstance(node.value, ast.Name) \
                and node.value.id in class_names:
            key = (ast.unparse(node), scopes[id(node)])
            if class_allowance.get(key, 0) > 0:
                class_allowance[key] -= 1
                class_access_ids.add(id(node))
    exempt_calls = {id(n.func) for n in ast.walk(tree)
                    if isinstance(n, ast.Call) and id(n) in exempt_ids}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            if node.id in bindings and isinstance(node.ctx, (ast.Store, ast.Del)):
                flag(node, f"imported name {node.id!r} rebound/deleted")
            if node.id.startswith("__") and node.id.endswith("__") \
                    and node.id not in entry.get("dunder_names", []):
                flag(node, f"dynamic dunder name {node.id!r} is not "
                           "registered for this file (loader/spec/builtins "
                           "and friends stay out by default)")
            if isinstance(node.ctx, ast.Load) and node.id in BANNED_NAMES:
                flag(node, f"capability {node.id!r} is not in any profile")
            if isinstance(node.ctx, ast.Load) and node.id == "getattr" \
                    and id(node) not in exempt_calls:
                flag(node, "open getattr (exact exemption required)")
        elif isinstance(node, ast.arg) and (node.arg in bindings or (
                node.arg.startswith("__") and node.arg.endswith("__"))):
            flag(node, f"parameter shadows import or is dynamic {node.arg!r}")
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                               ast.ClassDef)) and node.name in bindings:
            flag(node, f"definition shadows import {node.name!r}")
        elif isinstance(node, ast.ExceptHandler) and node.name in bindings:
            flag(node, f"except target shadows import {node.name!r}")
        elif isinstance(node, (ast.Global, ast.Nonlocal)) \
                and bindings & set(node.names):
            flag(node, "global/nonlocal on an imported name")
        elif isinstance(node, (ast.MatchAs, ast.MatchStar)) \
                and node.name in bindings:
            flag(node, f"match capture shadows import {node.name!r}")
        elif isinstance(node, ast.MatchMapping) and node.rest in bindings:
            flag(node, f"match rest shadows import {node.rest!r}")
        elif isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "type" \
                    and len(node.args) != 1:
                flag(node, "type() construction is not in any profile")
        elif isinstance(node, ast.ClassDef):
            if node.keywords:
                flag(node, "metaclass/keyword class construction refused")
            for base in node.bases:
                if not isinstance(base, ast.Name) or base.id not in (
                        local_classes | set(symbols) | BUILTIN_BASES):
                    flag(node, f"base {ast.unparse(base)!r} is not a local "
                               "class, approved symbol or plain builtin")
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)):
            for decorator in node.decorator_list:
                target = decorator.func if isinstance(decorator, ast.Call) \
                    else decorator
                if not isinstance(target, ast.Name) or target.id not in (
                        set(symbols) | BUILTIN_DECORATORS | local_classes | local_functions):
                    flag(node, f"decorator {ast.unparse(decorator)!r} refused")
    # Bare module objects and attribute surfaces.
    parents = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[id(child)] = node
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in modules \
                and isinstance(node.ctx, ast.Load):
            parent = parents.get(id(node))
            if not (isinstance(parent, ast.Attribute) and parent.value is node):
                flag(node, f"bare module object {node.id!r} (approved "
                           "attribute chains only)")
        if isinstance(node, ast.Attribute):
            shape = ast.unparse(node)
            if node.attr == "mro":
                flag(node, f"reflection through mro(): {shape!r}")
            if node.attr not in entry.get("attribute_names", []):
                flag(node, f"attribute {node.attr!r} is not in this file's "
                           "registered attribute surface (a wall clock or "
                           "effect reached through an instance, a stored "
                           "type() or any other receiver is still outside "
                           "the surface; new attributes are a registry diff)")
            if isinstance(node.ctx, (ast.Store, ast.Del)) \
                    and id(node) not in own_mutations \
                    and shape not in entry.get("mutations", []):
                flag(node, f"attribute mutation {shape!r} refused: only a "
                           "real method's unrebound self (first parameter, "
                           "class body, never rebound/shadowed) or a "
                           "registered mutation may be mutated, never an "
                           "approved module/symbol or an object handed in "
                           "under the name self")
            if isinstance(node.ctx, ast.Load) \
                    and isinstance(node.value, ast.Name) \
                    and node.value.id in class_names \
                    and id(node) not in class_access_ids:
                flag(node, f"class access {shape!r} refused: taking a "
                           "method, descriptor or attribute off a class "
                           "is default-deny (no MRO or override winner is "
                           "computed); call it on an instance, or register "
                           "this exact shape, scope and count")
            if node.attr.startswith("__") and id(node) not in exempt_ids:
                flag(node, f"dunder access {shape!r} (exact exemption required)")
            if isinstance(node.value, ast.Call) \
                    and isinstance(node.value.func, ast.Name) \
                    and node.value.func.id == "type" and id(node) not in exempt_ids:
                flag(node, f"reflection through type(): {shape!r}")
            chain, cursor = [], node
            while isinstance(cursor, ast.Attribute):
                chain.append(cursor.attr)
                cursor = cursor.value
            if isinstance(cursor, ast.Name) and cursor.id in modules:
                full = modules[cursor.id] + "." + ".".join(reversed(chain))
                if full not in entry.get("attributes", []):
                    flag(node, f"module attribute {full!r} not approved")
            elif isinstance(cursor, ast.Name) and cursor.id in external_symbols \
                    and isinstance(node.value, ast.Name):
                module, symbol = external_symbols[cursor.id]
                full = f"{module}.{symbol}.{node.attr}"
                if full not in entry.get("symbol_attributes", []):
                    flag(node, f"symbol attribute {full!r} not approved "
                               "(wall clocks and friends stay out)")
    return problems



def check_tree(root) -> list:
    root = Path(root).resolve()
    problems = []
    try:
        registry = _load_registry(root / "scripts/clean_chain_registry.json")
    except (ValueError, OSError) as exc:
        return [f"registry unreadable: {exc}"]
    if set(registry) != {"schema_version", "threat_model", "files", "non_code"} \
            or registry["schema_version"] != 1:
        problems.append("registry shape drift")
    on_disk = {p.relative_to(root).as_posix()
               for p in sorted((root / "scripts").rglob("*"))
               if p.is_file() and "__pycache__" not in p.parts}
    registered = set(registry["files"]) | set(registry["non_code"])
    if len(registry["non_code"]) != len(set(registry["non_code"])) \
            or set(registry["files"]) & set(registry["non_code"]):
        problems.append("file registered twice")
    for path in sorted(on_disk - registered):
        problems.append(f"{path}: unclassified script")
    for path in sorted(registered - on_disk):
        problems.append(f"{path}: classified but missing (frozen is not deleted)")
    for path, entry in sorted(registry["files"].items()):
        profile = entry.get("profile")
        if profile not in PROFILE_ROOTS:
            problems.append(f"{path}: unknown profile {profile!r}")
            continue
        if profile == "probe" and (root / path).is_file():
            text = (root / path).read_text(encoding="utf-8")
            problems.extend(f"{path}: isolation marker missing: {m!r}"
                            for m in PROBE_MARKERS if m not in text)
        if profile in ("legacy-advisory", "probe", "frozen"):
            if entry.get("imports") or entry.get("attributes"):
                problems.append(f"{path}: {profile} carries an allowlist "
                                "it could be mistaken for")
            continue
        for exemption in entry.get("exemptions", []):
            shape = exemption.get("shape", "")
            if set(exemption) != {"shape", "reason", "scope", "count"} or not exemption["reason"] \
                    or type(exemption.get("count")) is not int \
                    or exemption.get("count", 0) < 1 \
                    or not isinstance(exemption.get("scope"), str) \
                    or "*" in shape or not any(c in shape for c in "([."):
                problems.append(f"{path}: broad exemption {shape!r}")
        for approved in entry.get("imports", []):
            module = approved["module"]
            if "*" in json.dumps(approved):
                problems.append(f"{path}: wildcard approval {approved}")
            if module.split(".")[0] not in PROFILE_ROOTS[profile]:
                problems.append(f"{path}: {module!r} is outside the "
                                f"{profile} profile surface (old stack, "
                                "probe, statistics and process stay out)")
        if (root / path).is_file():
            problems.extend(check_source(
                (root / path).read_text(encoding="utf-8"),
                path=path, entry=entry))
    return problems


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", required=True)
    args = parser.parse_args()
    problems = check_tree(args.check)
    for problem in problems:
        print(problem)
    print(f"clean chain gate: {len(problems)} problem(s)")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
