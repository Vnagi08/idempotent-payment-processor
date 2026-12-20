"""Enforce the Clean Architecture dependency rule by static import inspection."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src"

FRAMEWORKS = {
    "fastapi",
    "pydantic",
    "pydantic_settings",
    "sqlalchemy",
    "aiokafka",
    "redis",
    "starlette",
}
FORBIDDEN: dict[str, set[str]] = {
    "domain": {"application", "infrastructure", "interfaces"} | FRAMEWORKS,
    "application": {"infrastructure", "interfaces"} | FRAMEWORKS,
    "infrastructure": {"interfaces"},
}


def _imported_top_level_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names.add(node.module.split(".")[0])
    return names


@pytest.mark.parametrize("layer", sorted(FORBIDDEN))
def test_layer_does_not_import_outer_layers(layer: str) -> None:
    violations = {
        str(py.relative_to(SRC)): bad
        for py in (SRC / layer).rglob("*.py")
        if (bad := _imported_top_level_modules(py) & FORBIDDEN[layer])
    }
    assert not violations, f"dependency rule violated: {violations}"
