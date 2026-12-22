"""Snowflake Automatic names. A new Pivot names a cell after its value without quotes, in upper case, written bare
when Snowflake reads it so (ACTIVE_SUM_AMOUNT, which a later gem can write as active_sum_amount), else quoted.
A Pivot upgraded from the old native Snowflake Pivot carries output.nativeNames and keeps the names native PIVOT
gave ('active'_SUM_AMOUNT). Other warehouses name cells as before.

The names are read by running the rendered SQL on DuckDB, which reports a column as written (bare or quoted).
"""
import importlib.util
import json
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render, render_code  # noqa: E402

GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "Pivot.py")

SCHEMA = [{"name": "REGION", "dataType": "String"}, {"name": "STATUS", "dataType": "String"},
          {"name": "YEAR", "dataType": "Integer"}, {"name": "DAY", "dataType": "Date"},
          {"name": "AMOUNT", "dataType": "Integer"}]
ROWS = [("east", "active", 2023, "2025-08-14", 5), ("east", "inactive", 2024, "2025-08-15", 7),
        ("west", "active", 2024, "2025-08-14", 3), ("west", "on hold", 2023, "2025-08-15", 2),
        ("west", "select", 2023, "2025-08-15", 1)]


@pytest.fixture(scope="module")
def con():
    duckdb = pytest.importorskip("duckdb")
    c = duckdb.connect()
    c.execute("CREATE TABLE in0 (region VARCHAR, status VARCHAR, year INTEGER, day DATE, amount INTEGER)")
    c.executemany("INSERT INTO in0 VALUES (?, ?, ?, ?, ?)", ROWS)
    return c


def args(columns, values, rows=None, output=None, filters=None):
    return (["in0"], SCHEMA, rows if rows is not None else [pc.x("region")], columns, values, filters or [], ", ",
            output if output is not None else {"grandTotals": False})


def names(con, sql):
    cur = con.execute(sql)
    return [c[0] for c in cur.description]


TWO_CALCS = [pc.calc("sum", "amount"), pc.calc("count", "amount")]


@pytest.mark.parametrize("columns,values,expected", [
    # text values, one calculation
    ([pc.fixed("status", "active", "inactive")], [pc.calc("sum", "amount")], ["ACTIVE", "INACTIVE"]),
    # text values, two calculations
    ([pc.fixed("status", "active", "inactive")], TWO_CALCS,
     ["ACTIVE_SUM_AMOUNT", "ACTIVE_COUNT_AMOUNT", "INACTIVE_SUM_AMOUNT", "INACTIVE_COUNT_AMOUNT"]),
    # a calculation's alias, and a value's alias
    ([pc.fixed("status", pc.x("active", "Live"), "inactive")], [pc.calc("sum", "amount", alias="total")],
     ["LIVE_TOTAL", "INACTIVE_TOTAL"]),
    # a custom calculation
    ([pc.fixed("status", "active")], [pc.calc("custom", "amount", None, "SUM(amount) * 2"), pc.calc("max", "amount")],
     ["ACTIVE_SUM_AMOUNT_2", "ACTIVE_MAX_AMOUNT"]),
])
def test_new_snowflake_names_are_upper_case_and_bare(con, columns, values, expected):
    sql = render("snowflake", args(columns, values))
    assert "'" not in "".join(names(con, sql))
    assert names(con, sql) == ["region"] + expected
    for n in expected:
        assert f" AS {n}" in sql and f'"{n}"' not in sql, sql


def test_a_later_gem_refers_to_a_new_name_without_quotes(con):
    sql = render("snowflake", args([pc.fixed("status", "active", "inactive")], TWO_CALCS))
    assert con.execute(f"SELECT region, active_sum_amount FROM ({sql}) ORDER BY region").fetchall() == \
        [("east", 5), ("west", 3)]


@pytest.mark.parametrize("columns,values,expected", [
    # numbers and dates: the raw value (no TO_DATE('...')), quoted since a name can't start with a digit
    ([pc.fixed("year", "2023", "2024")], [pc.calc("sum", "amount")], ["2023", "2024"]),
    ([pc.fixed("year", "2023")], TWO_CALCS, ["2023_SUM_AMOUNT", "2023_COUNT_AMOUNT"]),
    ([pc.fixed("day", "2025-08-14T00:00:00Z", "2025-08-15")], [pc.calc("sum", "amount")],
     ["2025-08-14", "2025-08-15"]),
    # a value with a space, a reserved keyword
    ([pc.fixed("status", "on hold")], TWO_CALCS, ["ON HOLD_SUM_AMOUNT", "ON HOLD_COUNT_AMOUNT"]),
    ([pc.fixed("status", "select")], [pc.calc("sum", "amount")], ["SELECT"]),
])
def test_new_snowflake_names_that_cant_be_bare_are_quoted(con, columns, values, expected):
    sql = render("snowflake", args(columns, values))
    assert "TO_DATE" not in sql
    assert names(con, sql) == ["region"] + expected
    for n in expected:
        assert f' AS "{n}"' in sql, sql


def test_new_snowflake_names_stay_unique(con):
    # the Rows field is named "active" too: the cell gets _2, still bare
    sql = render("snowflake", args([pc.fixed("status", "active")], [pc.calc("sum", "amount")],
                                   rows=[pc.x("region", "active")]))
    assert names(con, sql) == ["active", "ACTIVE_2"]
    assert " AS ACTIVE_2" in sql


def test_new_snowflake_pivot_with_the_old_gems_settings_is_not_native(con):
    """Rows *, one value, no grand totals: native PIVOT would name the cells 'active'; a new Pivot doesn't use it."""
    sql = render("snowflake", args([pc.fixed("status", "active", "inactive")], [pc.calc("sum", "amount")],
                                   rows=[pc.x("*")]))
    assert "PIVOT" not in sql, sql
    assert names(con, sql) == ["region", "year", "day", "ACTIVE", "INACTIVE"]


def test_new_snowflake_names_of_values_read_when_the_model_runs(con):
    def run_query(q):
        return [("~active",), ("~on hold",)]
    sql = render("snowflake", args([pc.all_values("status")], TWO_CALCS), run_query=run_query)
    assert names(con, sql) == ["region", "ACTIVE_SUM_AMOUNT", "ACTIVE_COUNT_AMOUNT", "ON HOLD_SUM_AMOUNT",
                               "ON HOLD_COUNT_AMOUNT"]


# ------------------------------------------------------------------------------------------------- upgraded Pivots

def test_native_names_keep_the_old_snowflake_names(con):
    native = {"grandTotals": False, "nativeNames": True}
    sql = render("snowflake", args([pc.fixed("status", "active", "inactive")], TWO_CALCS, output=native))
    assert names(con, sql) == ["region", "'active_SUM_AMOUNT'", "'active_COUNT_AMOUNT'", "'inactive_SUM_AMOUNT'",
                               "'inactive_COUNT_AMOUNT'"]
    sql = render("snowflake", args([pc.fixed("day", "2025-08-14")], TWO_CALCS, output=native))
    assert names(con, sql) == ["region", "TO_DATE('2025-08-14')_SUM_AMOUNT", "TO_DATE('2025-08-14')_COUNT_AMOUNT"]
    # the old gem's settings: native PIVOT, as the old gem wrote it
    sql = render("snowflake", args([pc.fixed("status", "active", "inactive")], [pc.calc("sum", "amount")],
                                   rows=[pc.x("*")], output=native))
    assert sql == "SELECT * FROM in0 PIVOT(SUM(amount) FOR status IN ('active', 'inactive'))"


# ------------------------------------------------------------------------------------------------- other warehouses

@pytest.mark.parametrize("dialect,expected", [
    ("databricks", ["active_sum_amount", "active_count_amount"]),
    ("bigquery", ["sum_amount_active", "count_amount_active"]),
    ("duckdb", ["active_sum(amount)", "active_count(amount)"]),
])
def test_other_warehouses_name_cells_as_before(con, dialect, expected):
    # grand totals on: the conditional form, which names the cells itself
    columns = [pc.fixed("status", "active")]
    sql = render(dialect, args(columns, TWO_CALCS, output={}))
    marked = render(dialect, args(columns, TWO_CALCS, output={"nativeNames": True}))
    assert sql == marked
    found = re.findall(r" AS (`[^`]+`|\"[^\"]+\")", sql)
    assert [f[1:-1] for f in found] == expected, sql


# ------------------------------------------------------------------------------------------------- the gem

@pytest.fixture(scope="module")
def gem():
    pytest.importorskip("prophecy")
    spec = importlib.util.spec_from_file_location("pivot_names_gem_under_test", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module.Pivot()


def _upgraded_snowflake_pivot(gem):
    """A Pivot upgraded from the native Snowflake Pivot SUM(amount) FOR quarter IN ('Q1', 'Q2'): Rows *, no grand
    totals, and output.nativeNames set."""
    m = sys.modules[type(gem).__module__]
    return m.Pivot.PivotProperties(
        relation_name=["in0"], schema=json.dumps(pc.schema("snowflake")),
        rows=[m.PExpr(expression=m.ExprText("*"))],
        columns=[m.PivotColumn(column=m.PExpr(expression=m.ExprText("quarter")), valuesMode="fixed",
                               values=[m.PExpr(expression=m.ExprText("Q1")), m.PExpr(expression=m.ExprText("Q2"))])],
        values=[m.PivotValue(calculation="sum", column=m.PExpr(expression=m.ExprText("amount")))],
        filters=[], separator=", ", output=m.PivotOutput(grandTotals=False, nativeNames=True))


def test_upgraded_snowflake_pivot_carries_the_marker_through_its_macro_call(gem):
    from prophecy.cb.sql.Component import BasicMacroProperties
    props = _upgraded_snowflake_pivot(gem)
    assert props.output.nativeNames is True
    code = gem.apply(props)
    assert "'nativeNames': True" in code, code
    assert render_code("snowflake", code) == "SELECT * FROM in0 PIVOT(SUM(amount) FOR quarter IN ('Q1', 'Q2'))"
    reopened = gem.loadProperties(BasicMacroProperties(macroName="Pivot", projectName="prophecy_basics",
                                                       parameters=gem.unloadProperties(props).parameters))
    assert reopened.output.nativeNames is True
    assert reopened.output == props.output
    assert render_code("snowflake", gem.apply(reopened)) == render_code("snowflake", code)


def test_new_pivot_has_no_marker_in_its_macro_call(gem):
    from prophecy.cb.sql.Component import BasicMacroProperties
    form = next(f for f in pc.FORMS if f["id"] == "native_rows")
    props = gem._properties_from(form, relation_name=["in0"])
    assert props.output.nativeNames is None
    assert "nativeNames" not in gem.apply(props)
    reopened = gem.loadProperties(BasicMacroProperties(macroName="Pivot", projectName="prophecy_basics",
                                                       parameters=gem.unloadProperties(props).parameters))
    assert reopened.output.nativeNames is None


# Databricks and BigQuery can't store some characters in a column name: a run of them becomes one '_', and the '_'
# that only stands for them at the start or end is left out (active_sum(amount) -> active_sum_amount, not
# active_sum_amount_).
@pytest.mark.parametrize("dialect,raw,expected", [
    ("databricks", "active_sum(amount)", "active_sum_amount"),
    ("databricks", "on hold_count(amount)", "on_hold_count_amount"),
    ("databricks", "(blank)", "blank"),
    ("databricks", "a_", "a_"),
    ("databricks", "a_(b)", "a_b"),
    ("databricks", "a_)", "a"),
    ("databricks", "plain", "plain"),
    ("bigquery", "sum(amount)_active", "sum_amount_active"),
    ("bigquery", "x.y", "x_y"),
    ("snowflake", "active_sum(amount)", "active_sum(amount)"),
    ("duckdb", "active_sum(amount)", "active_sum(amount)"),
])
def test_pivot_storable_name(dialect, raw, expected):
    from pivot_render import _context
    _, _, call = _context(dialect, None, True, ("Pivot.sql",))
    assert call("pivot_storable_name")(dialect, raw) == expected


# ------------------------------------------------------------------------------------------------- Upgrade gem

def _e(text):
    return {"expression": {"expression": text, "_row_id": None}, "alias": None, "description": None, "_row_id": None}


def test_upgrade_gem_keeps_the_native_snowflake_names(gem):
    """A native Snowflake Pivot with Unique Values 'Q1', 'East', 'New York' named its columns with the
    quotes; Upgrade gem (migrateFrom) must mark the new Pivot with output.nativeNames so the names stay, and a later
    gem's SELECT "'Q1'" keeps working."""
    v1 = {"aggregateExpression": _e("SUM(AMOUNT)"), "pivotColumn": _e("REGION"),
          "pivotColumnValues": [_e("'Q1'"), _e("'East'"), _e("'New York'")], "expressions": [], "inputAlias": "in0"}
    fields = [["CHANNEL", "String"], ["REGION", "String"], ["AMOUNT", "Integer"]]
    migrated = gem.migrateFrom("Pivot", v1, fields)["properties"]
    assert migrated["output"].get("nativeNames") is True, migrated["output"]
    props = gem._properties_from(migrated, relation_name=migrated["relation_name"], schema=migrated["schema"])
    sql = render_code("snowflake", gem.apply(props))
    assert sql == "SELECT * FROM in0 PIVOT(SUM(AMOUNT) FOR REGION IN ('Q1', 'East', 'New York'))", sql
