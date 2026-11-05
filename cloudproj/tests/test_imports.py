"""Lazy in-function imports must resolve as package imports.

These imports run only deep inside Spark/Kafka code paths, so a bare
``import module`` (which fails because only cloudproj/ is on sys.path) would go
unnoticed until a long run crashes or a background thread dies silently.
"""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

import pytest

CLOUDPROJ = Path(__file__).resolve().parents[1]
PACKAGES = ("app", "pipelines", "experiments")


def _project_modules() -> set[str]:
    names = set()
    for pkg in PACKAGES:
        for f in (CLOUDPROJ / pkg).rglob("*.py"):
            names.add(f.stem)
    return names - {"__init__"}


def _nested_imports() -> list[tuple[str, int, str]]:
    """(file, line, module) for every import statement inside a function body."""
    found = []
    for pkg in PACKAGES:
        for f in sorted((CLOUDPROJ / pkg).rglob("*.py")):
            tree = ast.parse(f.read_text())
            for fn in ast.walk(tree):
                if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    continue
                for node in ast.walk(fn):
                    rel = str(f.relative_to(CLOUDPROJ))
                    if isinstance(node, ast.Import):
                        found += [(rel, node.lineno, a.name) for a in node.names]
                    elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                        found.append((rel, node.lineno, node.module))
    return found


def test_no_bare_imports_of_project_modules() -> None:
    project = _project_modules()
    bare = [f"{f}:{line} import {mod}" for f, line, mod in _nested_imports() if mod in project]
    assert not bare, "use the package path (pipelines.x / experiments.x): " + ", ".join(bare)


@pytest.mark.parametrize(
    "module",
    sorted({m for _, _, m in _nested_imports() if m.split(".")[0] in PACKAGES}),
)
def test_nested_project_imports_resolve(module: str) -> None:
    importlib.import_module(module)
