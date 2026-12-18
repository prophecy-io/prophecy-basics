"""Pivot dialog (Dec 16): the Ports column and one PivotBuilder (plain kind, no Atoms. prefix), which draws its own
collapsed "Advanced" card for the output options, so values, separator and output are bound on it and there is no
separate output-options component or card."""
import importlib.util
import os
import sys

import pytest

pytest.importorskip("prophecy")
try:
    # ColumnSelector is new in 1.8.88.dev4, which names PivotBuilder's kind PivotBuilder (dev3: Atoms.PivotBuilder)
    from prophecy.cb.ui.uispec import ColumnSelector, PivotBuilder  # noqa: F401
except ImportError:
    pytest.skip("needs ComponentBuilderPython 1.8.88.dev4 (PivotBuilder of kind PivotBuilder)", allow_module_level=True)

HERE = os.path.dirname(os.path.abspath(__file__))
GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "Pivot.py")


@pytest.fixture(scope="module")
def gem_module():
    spec = importlib.util.spec_from_file_location("pivot_dialog_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _nodes(node, out=None):
    out = [] if out is None else out
    if isinstance(node, dict):
        if "kind" in node:
            out.append(node)
        for v in node.values():
            _nodes(v, out)
    elif isinstance(node, list):
        for v in node:
            _nodes(v, out)
    return out


def test_the_builder_holds_the_output_options(gem_module):
    nodes = _nodes(gem_module.Pivot().dialog().json())
    kinds = [n["kind"] for n in nodes]
    assert "Atoms.PivotOutputOptions" not in kinds and "PivotOutputOptions" not in kinds
    assert "Layouts.Card" not in kinds and not any("Card" in k for k in kinds)
    assert "Atoms.PivotBuilder" not in kinds
    (builder,) = [n["properties"] for n in nodes if n["kind"] == "PivotBuilder"]
    assert "outputOptions" not in builder
    bound = {k: v for k, v in builder.items() if isinstance(v, str) and v.startswith("${")}
    assert bound == {
        "rows": "${component.properties.rows}",
        "pivotColumns": "${component.properties.columns}",
        "values": "${component.properties.values}",
        "filters": "${component.properties.filters}",
        "separator": "${component.properties.separator}",
        "output": "${component.properties.output}",
        "ports": "${component.ports.inputs}",
    }
    # the full list; the backend trims the entries carrying dialects per warehouse
    assert [c["value"] for c in builder["calculations"]] == gem_module.CALCULATION_KEYS
    columns = next(n for n in nodes if n["kind"] == "Layouts.Columns")
    assert [c["contains"][0]["kind"] for c in columns["contains"]] == ["Ports", "PivotBuilder"]
