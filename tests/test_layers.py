"""The package layers: contract <- observe <- handle <- core. A lower layer never imports a higher.

S and A run without the Coordinator, so ``observe`` and ``handle`` must work with ``core`` absent;
and the controller's side imports only ``contract``.
"""

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).parents[1] / "src" / "aeh"

# package -> the aeh packages it must not import
FORBIDDEN = {
    "contract": {"observe", "handle", "core", "adapters"},
    "observe": {"handle", "core", "adapters"},
    "handle": {"core", "adapters"},
}


def aeh_imports(path: Path) -> set[str]:
    """The top-level aeh packages a module imports, e.g. {"observe", "contract"}."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text())):
        names = []
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            names = [node.module]
        found |= {n.split(".")[1] for n in names if n.startswith("aeh.") and n.count(".") >= 1}
    return found


@pytest.mark.parametrize("package", sorted(FORBIDDEN))
def test_lower_layers_never_import_higher_ones(package: str) -> None:
    for path in sorted((SRC / package).rglob("*.py")):
        bad = aeh_imports(path) & FORBIDDEN[package]
        assert not bad, f"{path.relative_to(SRC)} imports aeh.{', aeh.'.join(sorted(bad))}"
