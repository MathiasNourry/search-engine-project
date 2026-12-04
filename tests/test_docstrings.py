"""Code convention: every function, method and class under src/ carries at least a one-line docstring."""

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src" / "newsearch"


def _missing(path: Path) -> list[str]:
    """`file:line name` of each function, method or class of `path` without a docstring."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return [
        f"{path.relative_to(SRC)}:{node.lineno} {node.name}"
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and not ast.get_docstring(node)
    ]


def test_every_definition_has_a_docstring() -> None:
    """Fails with the list of undocumented definitions, if any."""
    missing = [m for path in sorted(SRC.rglob("*.py")) for m in _missing(path)]
    assert not missing, "missing docstrings:\n" + "\n".join(missing)
