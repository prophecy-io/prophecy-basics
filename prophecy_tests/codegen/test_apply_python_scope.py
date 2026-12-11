"""applyPython is emitted on its own under star imports of pyspark.sql, .functions, .types and
prophecy.utils, so it must not rely on aliases or helpers defined at module level."""
import ast
from pathlib import Path

import pytest

GEMS = Path(__file__).resolve().parents[2] / "gems"


def module_only_names(tree):
    names = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            names |= {a.asname or a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            names |= {a.asname for a in node.names if a.asname and a.asname != a.name}
        elif isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names.add(node.name)
    return names


def unresolved_names(path):
    tree = ast.parse(path.read_text())
    apply = next(n for c in tree.body if isinstance(c, ast.ClassDef)
                 for n in c.body if isinstance(n, ast.FunctionDef) and n.name == "applyPython")
    local = {a.asname or a.name.split(".")[0]
             for n in ast.walk(apply) if isinstance(n, (ast.Import, ast.ImportFrom)) for a in n.names}
    local |= {n.id for n in ast.walk(apply) if isinstance(n, ast.Name) and not isinstance(n.ctx, ast.Load)}
    used = {n.id for n in ast.walk(apply) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}
    return sorted((used - local) & module_only_names(tree))


@pytest.mark.parametrize("gem", ["WeightedAverage", "RunningTotal"])
def test_apply_python_needs_no_module_level_alias(gem):
    assert unresolved_names(GEMS / f"{gem}.py") == []
