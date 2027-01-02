"""Which code a script's result rests on, and a hash of each piece.

``closure`` starts from every name a script uses out of this repository and follows it: a function, class or constant, then what that
one uses, across files. Each piece is hashed on its own, so an unrelated edit in the same file changes nothing and a changed helper
three files away is named. Text only: nothing is imported or run. Names built at run time (``getattr``) are not seen.
"""
from __future__ import annotations

import ast
import hashlib
from collections.abc import Iterable
from functools import lru_cache
from pathlib import Path


class _File:
    """One source file: its top-level definitions, and what each imported name stands for."""

    def __init__(self, repo: Path, path: str) -> None:
        self.repo, self.text = repo, (repo / path).read_bytes().replace(b"\r\n", b"\n").decode()
        self.lines = self.text.split("\n")
        self.defs: dict[str, list[ast.stmt]] = {}
        tree = ast.parse(self.text)
        for node in tree.body:
            for name in _names(node):
                self.defs.setdefault(name, []).append(node)
        self.tree, self.imports = tree, _imports(tree, path)

    def source(self, node: ast.stmt) -> str:
        first = min([node.lineno, *(d.lineno for d in getattr(node, "decorator_list", []))])
        return "\n".join(self.lines[first - 1:node.end_lineno])


def _names(node: ast.stmt) -> set[str]:
    """The names a top-level statement defines. Under a guard (``if``, ``try``) every name set there counts."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return {node.name}
    if isinstance(node, (ast.If, ast.Try)):
        return set().union(*(_names(x) for x in ast.iter_child_nodes(node) if isinstance(x, ast.stmt)),
                           *(_names(x) for h in getattr(node, "handlers", []) for x in h.body))
    targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, (ast.AnnAssign, ast.AugAssign)) else []
    return {x.id for t in targets for x in ast.walk(t) if isinstance(x, ast.Name) and isinstance(x.ctx, ast.Store)}


def _imports(tree: ast.AST, path: str) -> dict[str, tuple[str, str | None]]:
    """``{local name: (module, name in it or None for the module itself)}``, imports inside functions included."""
    package, out = Path(path).parent.parts, {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            base = ".".join([*package[:len(package) - node.level + 1], *([node.module] if node.module else [])]) if node.level else node.module
            for a in node.names:
                out[a.asname or a.name] = (base, a.name)
        elif isinstance(node, ast.Import):
            for a in node.names:
                out[a.asname or a.name.split(".")[0]] = (a.name if a.asname else a.name.split(".")[0], None)
    return out


def _file_of(repo: Path, module: str) -> str | None:
    base = module.replace(".", "/")
    return next((p for p in (f"{base}.py", f"{base}/__init__.py") if (repo / p).is_file()), None)


def closure(repo: Path, script: str, leave_out: Iterable[str] = ()) -> dict[str, str]:
    """``{"file::name": sha256}`` of everything ``script`` uses from the repository outside itself, ``leave_out`` files excepted."""
    load, skip = lru_cache(maxsize=None)(lambda p: _File(repo, p)), {*leave_out, script}
    pins: dict[str, str] = {}
    todo: list[tuple[str, str]] = []

    def look(path: str, node: ast.AST) -> None:
        file = load(path)
        for x in ast.walk(node):
            attribute = x.attr if isinstance(x, ast.Attribute) and isinstance(x.value, ast.Name) else None
            name = x.value.id if attribute else x.id if isinstance(x, ast.Name) else None
            if name is None:
                continue
            if name in file.defs:
                todo.append((path, name))
            elif name in file.imports:
                module, member = file.imports[name]
                if member is not None and _file_of(repo, f"{module}.{member}"):
                    module, member = f"{module}.{member}", None  # ``from package import module``
                member, target = member or attribute, _file_of(repo, module)
                if target and member:
                    todo.append((target, member))

    look(script, load(script).tree)
    while todo:
        path, name = todo.pop()
        key = f"{path}::{name}"
        if path in skip or key in pins:
            continue
        file = load(path)
        if name in file.defs:
            pins[key] = hashlib.sha256("\n".join(file.source(n) for n in file.defs[name]).encode()).hexdigest()
            for node in file.defs[name]:
                look(path, node)
        elif name in file.imports:                               # passed on from another file
            module, member = file.imports[name]
            target = _file_of(repo, module)
            if target and member:
                todo.append((target, member))
    return dict(sorted(pins.items()))
