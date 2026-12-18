"""Imputation applyPython, as PySpark codegen runs it.

Codegen emits only the body of applyPython as a standalone function, with self.props.<field> folded to
values: the gem's other methods do not exist at run time. A self.<helper>() call in applyPython therefore
fails the run with NameError ("name '_replacement_value' is not defined").
"""
import ast
import glob
import os
import sys
from types import SimpleNamespace

import pytest
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

from Imputation import Imputation

GEMS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../../gems")


def _self_accesses_other_than_props(path):
    with open(path) as f:
        tree = ast.parse(f.read())
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "applyPython":
            for sub in ast.walk(node):
                if (isinstance(sub, ast.Attribute) and isinstance(sub.value, ast.Name)
                        and sub.value.id == "self" and sub.attr != "props"):
                    found.append(f"{os.path.basename(path)}:{sub.lineno} self.{sub.attr}")
    return found


def test_apply_python_reads_only_self_props_in_every_gem():
    paths = sorted(glob.glob(os.path.join(GEMS_DIR, "*.py")))
    assert paths, "no gems found - check GEMS_DIR"
    offending = [hit for path in paths for hit in _self_accesses_other_than_props(path)]
    assert not offending, (
        "applyPython may only read self.props: PySpark codegen drops the gem's other methods, "
        f"so these fail at run time with NameError: {offending}"
    )


def make_props(**props):
    return SimpleNamespace(
        columnNames=props.get("columnNames", ["v"]),
        replaceIncomingType=props.get("replaceIncomingType", "null_val"),
        incomingUserValue=props.get("incomingUserValue", ""),
        replaceWithType=props.get("replaceWithType", "average"),
        replaceWithUserValue=props.get("replaceWithUserValue", ""),
        includeImputedIndicator=props.get("includeImputedIndicator", False),
        outputImputedAsSeparateField=props.get("outputImputedAsSeparateField", False),
    )


class _AsCodegen(ast.NodeTransformer):
    """self.props -> _props; any other self.<name> -> bare <name>, as in the generated function."""

    def visit_Attribute(self, node):
        self.generic_visit(node)
        if isinstance(node.value, ast.Name) and node.value.id == "self":
            return ast.copy_location(ast.Name("_props" if node.attr == "props" else node.attr, ast.Load()), node)
        return node


def apply_as_codegen(spark, df, **props):
    """Run Imputation.applyPython as a standalone function, without the class around it."""
    module = sys.modules[Imputation.__module__]
    with open(module.__file__) as f:
        tree = ast.parse(f.read())
    func = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "applyPython")
    func.args.args = [a for a in func.args.args if a.arg != "self"]
    func = ast.fix_missing_locations(_AsCodegen().visit(func))
    scope = {k: v for k, v in vars(module).items() if k != "Imputation"}
    scope["_props"] = make_props(**props)
    exec(compile(ast.Module([func], []), module.__file__, "exec"), scope)
    return scope["applyPython"](spark, df)


@pytest.fixture
def df(spark):
    schema = StructType([StructField("id", IntegerType()), StructField("v", DoubleType())])
    rows = [(1, 1.0), (2, 2.0), (3, 2.0), (4, 10.0), (5, None), (6, -1.0)]
    return spark.createDataFrame(rows, schema)


def values(result):
    return {r.id: r.v for r in result.collect()}


@pytest.mark.parametrize("replace_with,expected", [
    ("average", 14.0 / 5), ("median", 2.0), ("mode", 2.0), ("user", 7.0),
])
def test_null_values_are_replaced(spark, df, replace_with, expected):
    got = values(apply_as_codegen(spark, df, replaceWithType=replace_with, replaceWithUserValue="7"))
    assert got[5] == pytest.approx(expected)
    assert got[1] == 1.0 and got[6] == -1.0


def test_user_incoming_value_is_replaced_from_the_other_rows(spark, df):
    # -1 is the placeholder; the average is over the rows that are not -1 (mean skips the null)
    got = values(apply_as_codegen(spark, df, replaceIncomingType="user", incomingUserValue="-1",
                                  replaceWithType="average"))
    assert got[6] == pytest.approx(15.0 / 4)
    assert got[5] is None


def test_separate_field_and_indicator(spark, df):
    result = apply_as_codegen(spark, df, replaceWithType="user", replaceWithUserValue="0",
                              includeImputedIndicator=True, outputImputedAsSeparateField=True)
    assert result.columns == ["id", "v", "v_ImputedValue", "v_Indicator"]
    row = [r for r in result.collect() if r.id == 5][0]
    assert (row.v, row.v_ImputedValue, row.v_Indicator) == (None, 0.0, 1)


def test_no_columns_returns_input(spark, df):
    assert apply_as_codegen(spark, df, columnNames=[]) is df
