"""Guard: no new SQL text built by interpolating values into a string.

The rule (``CLAUDE.md``, ``.claude/rules/security.md``, ``docs/agent_preamble/
05_sql_safety.md``): SQL is a static string and every value is a bound
parameter. This test parses every tracked Python file outside the tests and
finds SQL that breaks the rule on its way into ``execute()``, ``text()`` or
``read_sql()`` (full list: ``SQL_ARGUMENT``).

What is found
  * an f-string with a ``{value}`` in it, ``"..." % x``, ``"...".format(x)``;
  * ``"..." + x``, ``sql += x``, ``" AND ".join(x)`` and ``.replace("{x}", y)``,
    unless every piece is a literal or an UPPER_CASE constant. Adding a constant
    is how this repo reuses reviewed SQL (``"... FROM " +
    VISIBLE_ORACLE_PREDICTIONS``), so that form stays allowed;
  * the same expressions when they reach the call through a variable, a loop, a
    list, a helper in the same file that returns SQL, or a helper in the same
    file that passes its argument on (``_rows(conn, sql)``).

What is not found: SQL that arrives from another module, from an object
attribute or from a dict. psycopg2's ``sql.SQL(...).format(...)`` quotes what it
inserts and is not a finding.

The baseline, ``tests/sql_fstring_baseline.json``, lists the sites that existed
when the guard was written, each with what a review found there. It only shrinks:
a new site fails, a fixed site whose entry is still listed fails, and the total
may not pass ``BASELINE_CEILING``. An entry is keyed by file and interpolated
expressions with a count, never by line number, so moving code inside a file or
rewording a query does not touch it, while one more interpolation does. When a
listed site moves to another file, move its count with it by hand.

After fixing a site, drop its entry with::

    python -m tests.test_no_sql_fstrings --prune

That command only removes. There is none that adds, on purpose.
"""

from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
import textwrap
import warnings
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parent.parent
BASELINE_PATH = Path(__file__).with_name("sql_fstring_baseline.json")

# Lower this when entries go. Never raise it.
BASELINE_CEILING = 305

# What a baseline entry may say about its site.
REVIEW_KINDS = {
    "constant": "only constants or literals from the code reach the SQL text",
    "clauses": "clause text is chosen from literals in the code; the values are bound",
    "bind-names": "only bind-parameter names, %s marks or driver-quoted rows (mogrify) are inserted",
    "number": "the value is a number, or is cast to one, before it is inserted",
    "checked-name": "a table or column name that is checked against a fixed list first",
    "internal-name": "a table, column or timeout given by the calling code or an operator, not by a request",
    "as-text": "a value is inserted as text rather than bound; bind it when the file is next touched",
    "cypher": "a Cypher query for Apache AGE, which must be inline text; its values are bound through "
              "execute_cypher, and a query that holds a quoted value is refused (store/graph.py)",
}

# Callee name -> position of its SQL argument.
SQL_ARGUMENT = {
    "execute": 0, "executemany": 0, "executescript": 0, "exec_driver_sql": 0,
    "execute_sql": 0, "read_sql": 0, "read_sql_query": 0, "copy_expert": 0,
    "mogrify": 0, "execute_values": 1, "execute_batch": 1,
}
SQL_KEYWORDS = ("sql", "query", "statement", "text")
SQLALCHEMY_TEXT = {"text", "literal_column", "DDL"}
# Returns one of two constants; see its docstring in store/options_provenance.py.
CONSTANT_SQL_FUNCTIONS = {"oracle_predictions_from"}

_CONSTANT_NAME = re.compile(r"_*[A-Z][A-Z0-9_]*$")
_SQL_HELPER_NAME = re.compile(r"sql|text|query|stmt", re.I)
_FUNCTION = (ast.FunctionDef, ast.AsyncFunctionDef)
_SAME_STRING = {"strip", "lstrip", "rstrip", "lower", "upper"}
_SAME_ELEMENTS = {"sorted", "list", "tuple", "set", "frozenset", "reversed"}


class _Scope:
    """Names bound in one module, class or function body."""

    def __init__(self, node: ast.AST, parent: _Scope | None) -> None:
        self.node, self.parent = node, parent
        self.values: dict[str, list[Any]] = defaultdict(list)
        self.appended: dict[str, list[ast.AST]] = defaultdict(list)
        self.extended: dict[str, list[ast.AST]] = defaultdict(list)
        args = node.args if isinstance(node, _FUNCTION) else None
        self.params = [a.arg for a in (*args.posonlyargs, *args.args)] if args else []
        self.keyword_only = [a.arg for a in args.kwonlyargs] if args else []

    def lookup(self, name: str) -> tuple[_Scope | None, list[Any]]:
        """The scope that binds ``name`` and what it binds; ``[]`` for a parameter."""
        scope: _Scope | None = self
        while scope is not None:
            if name in scope.values:
                return scope, scope.values[name]
            if name in scope.params or name in scope.keyword_only:
                return scope, []
            scope = scope.parent
        return None, []


# An evaluated expression: (is it static text?, [(interpolating node, scope), ...]).
# (False, []) means "unknown": no interpolation seen, but not a constant either.
_Result = tuple[bool, list[tuple[ast.AST, _Scope]]]
_STATIC: _Result = (True, [])
_UNKNOWN: _Result = (False, [])


class _FileScan(ast.NodeVisitor):
    """Collects bindings and calls, then follows each SQL argument back."""

    def __init__(self, source: str) -> None:
        self.text_names: set[str] = set()
        self.sqlalchemy_names: set[str] = set()
        self.calls: list[tuple[ast.Call, _Scope]] = []
        self.functions: dict[str, list[_Scope]] = defaultdict(list)
        self.returns: dict[_Scope, list[ast.AST]] = defaultdict(list)
        self.wrappers: dict[str, dict[str, int]] = defaultdict(dict)  # function -> parameter -> position
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(source)
        self.scope = _Scope(tree, None)
        self.visit(tree)

    # -- collection ---------------------------------------------------------

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        if (node.module or "").split(".")[0] == "sqlalchemy":
            self.text_names |= {a.asname or a.name for a in node.names if a.name in SQLALCHEMY_TEXT}

    def visit_Import(self, node: ast.Import) -> None:
        self.sqlalchemy_names |= {
            a.asname or "sqlalchemy" for a in node.names if a.name.split(".")[0] == "sqlalchemy"
        }

    def _visit_body(self, node: Any) -> None:
        for decorator in node.decorator_list:
            self.visit(decorator)
        outer = self.scope
        self.scope = _Scope(node, outer)
        if isinstance(node, _FUNCTION):
            self.functions[node.name].append(self.scope)
        for child in node.body:
            self.visit(child)
        self.scope = outer

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _visit_body

    def _bind(self, target: ast.AST, value: Any) -> None:
        if isinstance(target, ast.Name):
            self.scope.values[target.id].append(value)
        elif isinstance(target, (ast.Tuple, ast.List)):
            pairwise = isinstance(value, (ast.Tuple, ast.List)) and len(value.elts) == len(target.elts)
            for i, element in enumerate(target.elts):
                self._bind(element, value.elts[i] if pairwise else ("item", value, i))

    def visit_Assign(self, node: ast.Assign) -> None:
        for target in node.targets:
            self._bind(target, node.value)
        self.generic_visit(node)

    def visit_AnnAssign(self, node: ast.AnnAssign) -> None:
        if node.value is not None:
            self._bind(node.target, node.value)
        self.generic_visit(node)

    def visit_NamedExpr(self, node: ast.NamedExpr) -> None:
        self._bind(node.target, node.value)
        self.generic_visit(node)

    def visit_AugAssign(self, node: ast.AugAssign) -> None:
        if isinstance(node.target, ast.Name) and isinstance(node.op, (ast.Add, ast.Mod)):
            self.scope.values[node.target.id].append(("augmented", node))
        self.generic_visit(node)

    def visit_For(self, node: Any) -> None:
        self._bind(node.target, ("each", node.iter))
        self.generic_visit(node)

    visit_AsyncFor = visit_comprehension = visit_For

    def visit_Return(self, node: ast.Return) -> None:
        if node.value is not None:
            self.returns[self.scope].append(node.value)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        self.calls.append((node, self.scope))
        func = node.func
        if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name) and node.args:
            if func.attr == "append":
                self.scope.appended[func.value.id].append(node.args[0])
            elif func.attr == "insert":
                self.scope.appended[func.value.id].append(node.args[-1])
            elif func.attr == "extend":
                self.scope.extended[func.value.id].append(node.args[0])
        self.generic_visit(node)

    # -- evaluation ---------------------------------------------------------

    def _eval(self, expr: Any, scope: _Scope, seen: frozenset) -> _Result:
        if isinstance(expr, tuple):
            return self._eval_reference(expr, scope, seen)
        if (id(expr), id(scope)) in seen:
            return _STATIC
        seen = seen | {(id(expr), id(scope))}
        if isinstance(expr, ast.Constant):
            return _STATIC
        if isinstance(expr, ast.JoinedStr):
            interpolates = any(isinstance(v, ast.FormattedValue) for v in expr.values)
            return (False, [(expr, scope)]) if interpolates else _STATIC
        if isinstance(expr, ast.BinOp):
            if isinstance(expr.op, ast.Add):
                return self._eval_concat(expr, _addends(expr), scope, seen)
            if isinstance(expr.op, ast.Mod):
                return False, [(expr, scope)]
            return self._eval(expr.left, scope, seen)
        if isinstance(expr, ast.IfExp):
            return self._eval_all([(expr.body, scope), (expr.orelse, scope)], seen)
        if isinstance(expr, ast.BoolOp):
            return self._eval_all([(v, scope) for v in expr.values], seen)
        if isinstance(expr, ast.NamedExpr):
            return self._eval(expr.value, scope, seen)
        if isinstance(expr, ast.Name):
            owner, values = scope.lookup(expr.id)
            if values:
                return self._eval_all([(v, owner) for v in values], seen)
            return _STATIC if owner is None and _CONSTANT_NAME.match(expr.id) else _UNKNOWN
        if isinstance(expr, ast.Attribute):
            return _STATIC if _CONSTANT_NAME.match(expr.attr) else _UNKNOWN
        if isinstance(expr, ast.Call):
            return self._eval_call(expr, scope, seen)
        return _UNKNOWN

    def _eval_all(self, items: list[tuple[Any, _Scope]], seen: frozenset) -> _Result:
        static, sites = True, []
        for expr, scope in items:
            item_static, item_sites = self._eval(expr, scope, seen)
            static = static and item_static
            sites += item_sites
        return static, sites

    def _eval_concat(self, whole: ast.AST, parts: list[Any], scope: _Scope, seen: frozenset) -> _Result:
        results = [self._eval(part, scope, seen) for part in parts]
        sites = [site for _, found in results for site in found]
        if any(not static and not found for static, found in results):
            sites = [*sites, (whole, scope)]
        return not sites, sites

    def _eval_reference(self, ref: tuple, scope: _Scope, seen: frozenset) -> _Result:
        if ref[0] == "augmented":
            node = ref[1]
            if isinstance(node.op, ast.Mod):
                return False, [(node, scope)]
            return self._eval_concat(node, _addends(node.value), scope, seen)
        elements = self._elements_of(ref, scope, seen)
        return _UNKNOWN if elements is None else self._eval_all(elements, seen)

    def _elements_of(self, ref: Any, scope: _Scope, seen: frozenset) -> list[tuple[Any, _Scope]] | None:
        """What a loop target or an unpacked name can hold; ``None`` when unknown."""
        kind, source = ref[0], ref[1]
        if kind == "each":
            return None if isinstance(source, tuple) else self._elements(source, scope, seen)
        rows = self._elements_of(source, scope, seen) if isinstance(source, tuple) else None
        if rows is None:
            return None
        if not all(isinstance(r, (ast.Tuple, ast.List)) and ref[2] < len(r.elts) for r, _ in rows):
            return None
        return [(r.elts[ref[2]], s) for r, s in rows]

    def _elements(self, expr: Any, scope: _Scope, seen: frozenset) -> list[tuple[Any, _Scope]] | None:
        """(expression, scope) for each element of an iterable; ``None`` when unknown."""
        if ("elements", id(expr)) in seen:
            return []
        seen = seen | {("elements", id(expr))}
        if isinstance(expr, (ast.List, ast.Tuple, ast.Set)):
            if any(isinstance(e, ast.Starred) for e in expr.elts):
                return None
            return [(e, scope) for e in expr.elts]
        if isinstance(expr, ast.Dict):
            return None if None in expr.keys else [(k, scope) for k in expr.keys]
        if isinstance(expr, (ast.ListComp, ast.GeneratorExp, ast.SetComp)):
            return [(expr.elt, scope)]
        if isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name):
            if expr.func.id in _SAME_ELEMENTS and expr.args:
                return self._elements(expr.args[0], scope, seen)
        if isinstance(expr, ast.Call) and isinstance(expr.func, ast.Attribute):
            method, base = expr.func.attr, expr.func.value
            if method not in ("keys", "values", "items") or not isinstance(base, ast.Name):
                return None
            owner, dicts = scope.lookup(base.id)
            if not dicts or not all(isinstance(d, ast.Dict) and None not in d.keys for d in dicts):
                return None
            pairs = [(k, v) for d in dicts for k, v in zip(d.keys, d.values)]
            pick = {"keys": lambda k, v: k, "values": lambda k, v: v,
                    "items": lambda k, v: ast.Tuple([k, v], ast.Load())}[method]
            return [(pick(k, v), owner) for k, v in pairs]
        if isinstance(expr, ast.Name):
            owner, values = scope.lookup(expr.id)
            if not values:
                return None
            found = [(e, owner) for e in owner.appended.get(expr.id, [])]
            for value in [*values, *owner.extended.get(expr.id, [])]:
                if isinstance(value, tuple):
                    return None
                more = self._elements(value, owner, seen)
                if more is None:
                    return None
                found += more
            return found
        return None

    def _eval_call(self, call: ast.Call, scope: _Scope, seen: frozenset) -> _Result:
        func, first = call.func, [(a, scope) for a in call.args[:1]]
        if self._is_text(func):
            return self._eval_all(first, seen)
        if isinstance(func, ast.Name):
            name = func.id
            if name in ("str", "dedent"):
                return self._eval_all(first, seen)
        elif isinstance(func, ast.Attribute):
            name, base = func.attr, func.value
            if _is_psycopg_composed(base):
                return _STATIC
            if name in ("format", "format_map"):
                return False, [(call, scope)]
            if name in _SAME_STRING:
                return self._eval(base, scope, seen)
            if name == "dedent":
                return self._eval_all(first, seen)
            if name == "replace":
                return self._eval_concat(call, [base, *call.args], scope, seen)
            if name == "join" and call.args:
                elements = self._elements(call.args[0], scope, seen)
                if elements is not None:
                    static, sites = self._eval_all(elements, seen)
                    if static or sites:
                        return static, sites
                return False, [(call, scope)]
        else:
            return _UNKNOWN
        if name in CONSTANT_SQL_FUNCTIONS:
            return _STATIC
        own = isinstance(func, ast.Name) or (isinstance(base, ast.Name) and base.id in ("self", "cls"))
        if own and self.functions.get(name):
            if ("function", name) in seen:
                return _STATIC
            returned = [(r, s) for s in self.functions[name] for r in self.returns.get(s, [])]
            return self._eval_all(returned, seen | {("function", name)}) if returned else _UNKNOWN
        if _SQL_HELPER_NAME.search(name):  # e.g. visible_sql("...", viewer) from another module
            return False, self._eval_all(first, seen)[1]
        return _UNKNOWN

    def _is_text(self, func: ast.AST) -> bool:
        if isinstance(func, ast.Name):
            return func.id in self.text_names
        return (
            isinstance(func, ast.Attribute)
            and func.attr in SQLALCHEMY_TEXT
            and isinstance(func.value, ast.Name)
            and func.value.id in self.sqlalchemy_names
        )

    # -- SQL calls ----------------------------------------------------------

    def _sql_arguments(self, call: ast.Call) -> list[ast.AST]:
        func = call.func
        name = getattr(func, "attr", None) or getattr(func, "id", None)
        if self._is_text(func):
            places = [(0, SQL_KEYWORDS)]
        elif name in SQL_ARGUMENT:
            places = [(SQL_ARGUMENT[name], SQL_KEYWORDS)]
        else:
            places = [(position, (param,)) for param, position in self.wrappers.get(name, {}).items()]
        found = []
        for position, keywords in places:
            leading = call.args[: position + 1]
            if len(leading) > position and not any(isinstance(a, ast.Starred) for a in leading):
                found.append(leading[position])
            else:
                found += [k.value for k in call.keywords if k.arg in keywords][:1]
        return found

    @staticmethod
    def _replaced_by(name: str, load: ast.AST, function: ast.AST) -> ast.AST | None:
        """The last value ``name`` is always given before ``load`` runs; ``None`` when its first one may reach it."""
        latest, node = None, function
        while node is not None:
            inner = None
            for _, field in ast.iter_fields(node):
                given = latest
                for child in field if isinstance(field, list) else [field]:
                    if not isinstance(child, ast.AST):
                        continue
                    if any(n is load for n in ast.walk(child)):
                        inner, latest = child, given
                        break
                    targets = child.targets if isinstance(child, ast.Assign) else [getattr(child, "target", None)]
                    if isinstance(child, (ast.Assign, ast.AnnAssign)) and child.value is not None:
                        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
                            given = child.value
                if inner is not None:
                    break
            node = inner
        return latest

    def _note_wrapper(self, argument: ast.AST, scope: _Scope) -> bool:
        """Remember a function that hands its own parameters to a SQL call, directly or through local names."""
        noted, seen, todo = False, set(), [(argument, scope)]
        while todo:
            expr, scope = todo.pop()
            if id(expr) in seen or isinstance(expr, tuple) and expr[0] != "augmented":
                continue
            seen.add(id(expr))
            if isinstance(expr, tuple):  # q += x
                todo.append((expr[1].value, scope))
            elif isinstance(expr, ast.Call):
                func = expr.func
                if self._is_text(func) or getattr(func, "id", None) in ("str", "dedent"):
                    todo += [(a, scope) for a in expr.args[:1]]
                elif isinstance(func, ast.Attribute) and func.attr in _SAME_STRING:
                    todo.append((func.value, scope))
            elif isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
                todo += [(expr.left, scope), (expr.right, scope)]
            elif isinstance(expr, ast.IfExp):
                todo += [(expr.body, scope), (expr.orelse, scope)]
            elif isinstance(expr, ast.BoolOp):
                todo += [(v, scope) for v in expr.values]
            elif isinstance(expr, ast.NamedExpr):
                todo.append((expr.value, scope))
            elif isinstance(expr, ast.Name):
                owner, values = scope.lookup(expr.id)
                if owner is None:
                    continue
                replaced = self._replaced_by(expr.id, expr, owner.node) if owner is scope else None
                if replaced is not None:  # neither the caller's value nor an earlier one gets this far
                    start = (replaced.lineno, replaced.col_offset)
                    nodes = [(v[1] if isinstance(v, tuple) else v, v) for v in values]
                    values = [v for n, v in nodes if isinstance(n, tuple) or (n.lineno, n.col_offset) >= start]
                todo += [(v, owner) for v in values]
                if replaced is None and (expr.id in owner.params or expr.id in owner.keyword_only):
                    known = self.wrappers[owner.node.name]
                    if expr.id not in known:
                        params = [p for p in owner.params if p not in ("self", "cls")]
                        known[expr.id] = params.index(expr.id) if expr.id in params else 99  # keyword-only
                        noted = True
        return noted

    def sites(self) -> list[tuple[str, int]]:
        """``(key, line)`` for every interpolated SQL expression in the file."""
        found: dict[int, tuple[str, int]] = {}
        again = True
        while again:  # a wrapper found late can make an earlier call a SQL call
            again = False
            for call, scope in self.calls:
                for argument in self._sql_arguments(call):
                    for node, where in self._eval(argument, scope, frozenset())[1]:
                        found[id(node)] = (self._inserted(node, where), node.lineno)
                    again = self._note_wrapper(argument, scope) or again
        return sorted(found.values(), key=lambda site: site[1])

    def _inserted(self, node: ast.AST, scope: _Scope) -> str:
        """The interpolated expressions, as the stable part of a site's key."""
        if isinstance(node, ast.JoinedStr):
            parts = [v.value for v in node.values if isinstance(v, ast.FormattedValue)]
        elif isinstance(node, ast.Call):
            parts = [*node.args, *(k.value for k in node.keywords)]
            if node.func.attr == "replace":
                parts = parts[1:]
        elif isinstance(node.op, ast.Mod):
            parts = [node.right if isinstance(node, ast.BinOp) else node.value]
        else:
            parts = _addends(node if isinstance(node, ast.BinOp) else node.value)
            parts = [p for p in parts if self._eval(p, scope, frozenset()) == _UNKNOWN]
        return " ".join("{" + _render(p) + "}" for p in parts)


def _addends(expr: ast.AST) -> list[ast.AST]:
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        return [*_addends(expr.left), *_addends(expr.right)]
    return [expr]


def _is_psycopg_composed(expr: ast.AST) -> bool:
    """``sql.SQL("...")`` or a chain that starts with it."""
    while isinstance(expr, ast.Call):
        if (getattr(expr.func, "attr", None) or getattr(expr.func, "id", None)) == "SQL":
            return True
        expr = getattr(expr.func, "value", None)
    return False


def _render(expr: ast.AST) -> str:
    """Source text of an expression, the same on every supported Python version."""
    if any(isinstance(n, ast.JoinedStr) for n in ast.walk(expr)):  # quoting differs by version
        return " ".join(n.id for n in ast.walk(expr) if isinstance(n, ast.Name))
    return " ".join(ast.unparse(expr).split())


def find_sites(source: str) -> list[tuple[str, int]]:
    """``(key, line)`` for every interpolated SQL expression in ``source``."""
    return _FileScan(source).sites()


@lru_cache(maxsize=1)
def _scan_repo() -> dict[str, list[tuple[str, int]]]:
    listed = subprocess.run(
        ["git", "-C", str(REPO), "ls-files", "-z", "--cached", "--others", "--exclude-standard", "*.py"],
        capture_output=True, check=True, text=True,
    ).stdout
    found: dict[str, list[tuple[str, int]]] = {}
    for path in sorted(p for p in listed.split("\0") if p):
        name = path.rsplit("/", 1)[-1]
        if path.startswith("tests/") or name.startswith("test_") or name == "conftest.py":
            continue
        file = REPO / path
        if file.is_file() and (sites := find_sites(file.read_text(encoding="utf-8"))):
            found[path] = sites
    return found


def _load_baseline() -> dict[str, dict[str, list[Any]]]:
    """``{path: {key: [count, review kind]}}``."""
    return json.loads(BASELINE_PATH.read_text(encoding="utf-8"))


def _compare(
    found: dict[str, list[tuple[str, int]]], baseline: dict[str, dict[str, list[Any]]]
) -> tuple[list[str], list[str]]:
    """``(new sites, stale entries)``, each as readable lines."""
    new, stale = [], []
    for path in sorted({*found, *baseline}):
        counts = Counter(key for key, _ in found.get(path, []))
        allowed = {key: entry[0] for key, entry in baseline.get(path, {}).items()}
        for key in sorted({*counts, *allowed}):
            have, may = counts.get(key, 0), allowed.get(key, 0)
            if have > may:
                lines = ", ".join(str(line) for k, line in found[path] if k == key)
                new.append(f"{path} (line {lines}) {key}: {have} found, {may} allowed")
            elif have < may:
                stale.append(f"{path} {key}: {have} found, {may} listed")
    return new, stale


def prune() -> int:
    """Drop fixed sites from the baseline. Never adds one. Returns the new total."""
    baseline, found = _load_baseline(), _scan_repo()
    kept: dict[str, dict[str, list[Any]]] = {}
    for path, entries in baseline.items():
        counts = Counter(key for key, _ in found.get(path, []))
        left = {k: [min(n, counts[k]), kind] for k, (n, kind) in entries.items() if counts[k]}
        if left:
            kept[path] = left
    _write_baseline(kept)
    return _total(kept)


def _write_baseline(baseline: dict[str, dict[str, list[Any]]]) -> None:
    files = []
    for path, entries in sorted(baseline.items()):
        rows = ",\n".join(f"    {json.dumps(k)}: {json.dumps(v)}" for k, v in sorted(entries.items()))
        files.append(f"  {json.dumps(path)}: {{\n{rows}\n  }}")
    BASELINE_PATH.write_text("{\n" + ",\n".join(files) + "\n}\n", encoding="utf-8")


def _total(baseline: dict[str, dict[str, list[Any]]]) -> int:
    return sum(entry[0] for entries in baseline.values() for entry in entries.values())


# -- the guard --------------------------------------------------------------


def test_no_new_interpolated_sql() -> None:
    new, _ = _compare(_scan_repo(), _load_baseline())
    assert not new, (
        "SQL text built by interpolation:\n  " + "\n  ".join(new)
        + "\nWrite the statement as one static string and bind the values "
        '(text("... WHERE id = :id"), {"id": value}); for a list use = ANY(:ids), for an interval '
        "make_interval(days => :days). Do not add the site to the baseline."
    )


def test_baseline_has_no_fixed_sites() -> None:
    _, stale = _compare(_scan_repo(), _load_baseline())
    assert not stale, (
        "These baseline entries no longer match the code:\n  " + "\n  ".join(stale)
        + "\nRun `python -m tests.test_no_sql_fstrings --prune` and lower BASELINE_CEILING."
    )


def test_baseline_only_shrinks_and_every_entry_is_reviewed() -> None:
    baseline = _load_baseline()
    assert _total(baseline) <= BASELINE_CEILING, "the SQL interpolation baseline may only shrink"
    unreviewed = [
        f"{path} {key}: {entry}"
        for path, entries in baseline.items()
        for key, entry in entries.items()
        if entry[0] < 1 or entry[1] not in REVIEW_KINDS
    ]
    assert not unreviewed, f"no valid count and review kind: {unreviewed}"


# -- the guard's own tests --------------------------------------------------


def _keys(body: str) -> list[str]:
    """Findings in a module that imports ``text`` and runs ``body`` inside ``f``."""
    source = "from sqlalchemy import text\nLIMIT_SQL = ' LIMIT 5'\ndef f(conn, x, xs, sql):\n"
    return [key for key, _ in find_sites(source + textwrap.indent(textwrap.dedent(body), "    "))]


@pytest.mark.parametrize(
    ("body", "key"),
    [
        ("""conn.execute(text(f"SELECT * FROM t WHERE a = '{x}'"))""", "{x}"),
        ("""conn.execute("SELECT * FROM t WHERE a = '%s'" % x)""", "{x}"),
        ("""conn.execute(text("SELECT * FROM t WHERE a = {}".format(x)))""", "{x}"),
        ("""conn.execute(text("SELECT * FROM t WHERE a = " + x))""", "{x}"),
        ("""conn.execute(text("SELECT a FROM {t}".replace("{t}", x)))""", "{x}"),
        ("""conn.execute(text("SELECT * FROM t WHERE " + " AND ".join(xs)))""", "{xs}"),
        ("""pd.read_sql(f"SELECT * FROM {x}", conn)""", "{x}"),
        ("""pd.read_sql(sql=f"SELECT * FROM {x}", con=conn)""", "{x}"),
        ("""execute_values(conn, f"INSERT INTO {x} VALUES %s", xs)""", "{x}"),
        # through a variable, an augmented assignment, a list and a loop
        ("""
         q = f"SELECT * FROM {x}"
         conn.execute(text(q))
         """, "{x}"),
        ("""
         q = "SELECT * FROM t"
         q += " ORDER BY " + x
         conn.execute(text(q))
         """, "{x}"),
        ("""
         parts = ["SELECT * FROM t WHERE TRUE"]
         parts.append(f"AND a = '{x}'")
         conn.execute(text(" ".join(parts)))
         """, "{x}"),
        ("""
         parts = ["SELECT * FROM t WHERE TRUE"]
         parts.extend([f"AND a = '{x}'"])
         conn.execute(text(" ".join(parts)))
         """, "{x}"),
        ("""
         parts = ["SELECT * FROM t WHERE TRUE"]
         parts.insert(1, f"AND a = '{x}'")
         conn.execute(text(" ".join(parts)))
         """, "{x}"),
        ("""
         parts = ["SELECT * FROM t WHERE TRUE"]
         parts.extend(xs)
         conn.execute(text(" ".join(parts)))
         """, "{parts}"),
        ("""
         for q in ("SELECT 1", f"DROP TABLE {x}"):
             conn.execute(text(q))
         """, "{x}"),
        # through helpers in the same file
        ("""
         def build(name):
             return f"SELECT * FROM {name}"
         conn.execute(text(build(x)))
         """, "{name}"),
        ("""
         def rows(c, statement):
             return c.execute(text(statement)).fetchall()
         rows(conn, f"SELECT * FROM {x}")
         """, "{x}"),
        ("""
         def rows(c, query):
             stmt = query
             return c.execute(text(stmt))
         rows(conn, f"SELECT * FROM {x}")
         """, "{x}"),
        ("""
         def rows(c, query, *, tail=""):
             query = query.strip()
             return c.execute(text(query + LIMIT_SQL if tail else query))
         rows(conn, query=f"SELECT * FROM {x}")
         """, "{x}"),
        ("""
         def rows(c, query):
             if not query:
                 query = "SELECT 1"
             return c.execute(text(query))
         rows(conn, f"SELECT * FROM {x}")
         """, "{x}"),
        ("""
         def rows(c, query):
             stmt = query
             query = "SELECT 1"
             c.execute(text(query))
             return c.execute(text(stmt))
         rows(conn, f"SELECT * FROM {x}")
         """, "{x}"),
    ],
)
def test_interpolated_sql_is_found(body: str, key: str) -> None:
    assert _keys(body) == [key]


@pytest.mark.parametrize(
    "body",
    [
        """conn.execute(text("SELECT * FROM t WHERE a = :a"), {"a": x})""",
        """conn.execute("SELECT * FROM t WHERE a = %s", (x,))""",
        """conn.execute(text("SELECT a " "FROM t" + LIMIT_SQL))""",
        """conn.execute(text("SELECT a FROM " + VISIBLE_ORACLE_PREDICTIONS))""",
        """
        where = ["a = :a"]
        if x:
            where.append("b = :b")
        conn.execute(text("SELECT * FROM t WHERE " + " AND ".join(where)), {"a": x, "b": x})
        """,
        """
        where = ["a = :a"]
        where.extend(["b = :b", "c = :c"])
        conn.execute(text("SELECT * FROM t WHERE " + " AND ".join(where)), {"a": x, "b": x, "c": x})
        """,
        """
        q = "SELECT * FROM t"
        if x:
            q += " WHERE a = :a"
        conn.execute(text(q), {"a": x})
        """,
        """conn.execute(psycopg2.sql.SQL("SELECT * FROM {}").format(psycopg2.sql.Identifier(x)))""",
        """log.info(f"SELECT took {x}s")""",
        # A parameter that is always replaced first never carries the caller's string to SQL.
        """
        def rows(c, query):
            query = "SELECT 1"
            return c.execute(text(query))
        rows(conn, f"log-{x}")
        """,
        """
        def rows(c, label):
            stmt = label
            log.info(stmt)
            with c.begin() as tx:
                stmt = "SELECT 1"
                return tx.execute(text(stmt))
        rows(conn, f"log-{x}")
        """,
        """axis.text(0, 1, f"n = {x}")""",
        """conn.execute(text(sql), {"a": x})""",  # the caller's SQL: checked where it is written
    ],
)
def test_static_sql_and_other_strings_are_not_found(body: str) -> None:
    assert _keys(body) == []


def test_a_new_violation_fails_against_the_real_baseline() -> None:
    baseline = _load_baseline()
    path = "api/routers/price_alerts.py"  # clean today
    source = (REPO / path).read_text(encoding="utf-8")
    assert _compare({path: find_sites(source)}, {}) == ([], [])
    planted = source + textwrap.dedent('''
        def planted(conn, ticker):
            return conn.execute(text(f"SELECT * FROM sd_price_alerts WHERE ticker = '{ticker}'"))
    ''')
    new, _ = _compare({path: find_sites(planted)}, {path: baseline.get(path, {})})
    assert len(new) == 1 and "{ticker}: 1 found, 0 allowed" in new[0]


def test_key_survives_moves_and_rewording_but_not_a_new_value() -> None:
    listed = {"m.py": {"{x}": [1, "constant"]}}

    def compare(body: str) -> tuple[list[str], list[str]]:
        return _compare({"m.py": [(key, 1) for key in _keys(body)]}, listed)

    assert compare("""conn.execute(text(f"SELECT a FROM {x}"))""") == ([], [])
    assert compare("""y = 1\n\n\nconn.execute(text(f"SELECT a, b FROM {x} LIMIT 5"))""") == ([], [])
    new, stale = compare("""conn.execute(text(f"SELECT a FROM {sql}"))""")
    assert len(new) == 1 and len(stale) == 1
    second = """conn.execute(text(f"SELECT a FROM {x}")); conn.execute(text(f"DELETE FROM {x}"))"""
    assert "2 found, 1 allowed" in compare(second)[0][0]
    assert compare("""conn.execute(text("SELECT a FROM t"))""")[1] == ["m.py {x}: 0 found, 1 listed"]


def test_prune_only_removes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    listed = {"a.py": {"{x}": [2, "constant"], "{y}": [1, "as-text"]}, "gone.py": {"{x}": [1, "as-text"]}}
    module = sys.modules[__name__]
    monkeypatch.setattr(module, "BASELINE_PATH", tmp_path / "baseline.json")
    _write_baseline(listed)
    assert _load_baseline() == listed
    monkeypatch.setattr(module, "_scan_repo", lambda: {"a.py": [("{x}", 3), ("{z}", 9)]})
    assert prune() == 1
    assert _load_baseline() == {"a.py": {"{x}": [1, "constant"]}}


if __name__ == "__main__":
    if sys.argv[1:] != ["--prune"]:
        sys.exit("usage: python -m tests.test_no_sql_fstrings --prune")
    print(f"{prune()} sites left; set BASELINE_CEILING in {Path(__file__).name} to that number")
