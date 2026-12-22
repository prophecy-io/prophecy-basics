"""A Columns value with a space before or after it ("East ") is a different value from "East": the macro matches it as
written, and the upgrade of a native Pivot keeps the space, so "East" and "East " aren't reported as listed twice."""
import importlib.util
import os
import sys
import types

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "region", "dataType": "String"}, {"name": "channel", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]
ROWS = [("web", "East", 100), ("web", "East ", 250), ("store", "east", 300), ("web", "East", 100)]


def _args(values, output):
    return (["in0"], SCHEMA, [pc.x("channel")], [pc.fixed("region", *values)], [pc.calc("sum", "amount")], [], ", ",
            output)


def _run(values, output):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 (channel VARCHAR, region VARCHAR, amount INTEGER)")
    con.executemany("INSERT INTO in0 VALUES (?, ?, ?)", ROWS)
    sql = render("duckdb", _args(values, output))
    cur = con.execute(sql)
    names = [c[0] for c in cur.description]
    return sql, {r[0]: dict(zip(names[1:], r[1:])) for r in cur.fetchall()}


@pytest.mark.parametrize("output", [{"grandTotals": False}, {"grandTotals": True}],
                         ids=["native_pivot", "conditional_aggregation"])
def test_a_value_with_a_trailing_space_matches_only_itself(output):
    sql, rows = _run(["East "], output)
    assert "'East '" in sql, sql
    assert list(rows["web"].values()) == [250], (sql, rows)


@pytest.mark.parametrize("output", [{"grandTotals": False}, {"grandTotals": True}],
                         ids=["native_pivot", "conditional_aggregation"])
def test_east_and_east_with_a_space_are_two_columns(output):
    sql, rows = _run(["East", "East "], output)
    assert sorted(v for v in rows["web"].values()) == [200, 250], (sql, rows)


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake"])
def test_the_value_is_written_with_its_space_on_every_warehouse(dialect):
    sql = render(dialect, _args([" East "], {"grandTotals": True}))
    assert "= ' East '" in sql, sql


# ---------------------------------------------------------------------------------------- upgrade (migrateFrom)

GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "Pivot.py")


@pytest.fixture(scope="module")
def gem_module():
    pytest.importorskip("prophecy")
    try:
        from prophecy.cb.sql.MacroBuilderBase import InputPortRule, PropertyRule  # noqa: F401  (the rules API)
    except ImportError:
        pytest.skip("needs ComponentBuilderPython 1.8.88 (rules API)")
    spec = importlib.util.spec_from_file_location("pivot_gem_spaces_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _e(text, alias=None):
    return {"expression": {"expression": text, "_row_id": None}, "alias": alias, "description": None, "_row_id": None}


@pytest.mark.parametrize("component", ["DbPivot", "BQPivot"])
def test_an_upgraded_pivot_keeps_a_fetched_value_with_a_trailing_space(gem_module, component, monkeypatch):
    gem = gem_module.Pivot()
    v1 = {"mode": "simple", "aggregateFunctions": [_e("SUM")], "valueColumn": _e("order_amount"),
          "pivotColumn": _e("region"), "pivotColumnValues": [_e("East"), _e("East ")],
          "groupAliases": [_e("channel")], "isPivotColumnString": True, "inputAlias": "in0"}
    fields = [["region", "string"], ["channel", "string"], ["order_amount", "int"]]
    p = gem.migrateFrom(component, v1, fields)["properties"]
    assert [v["expression"]["expression"] for v in p["columns"][0]["values"]] == ["East", "East "]

    # only the Pivot rules: MacroSpec's own checks need the project's macro map
    monkeypatch.setattr(gem_module.MacroSpec, "validate", lambda self, context, component: [])
    extra = {"relation_name": p["relation_name"], "schema": p["schema"]}
    props = gem._properties_from(p, **extra)
    messages = [d.message for d in gem.validate(None, types.SimpleNamespace(properties=props))]
    assert not any("listed twice" in m for m in messages), messages
