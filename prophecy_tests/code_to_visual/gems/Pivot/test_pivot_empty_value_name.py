"""A Columns value that is an empty string ('') names its output column "empty" (EMPTY on Snowflake) instead of
giving a column with no name (`` on Databricks), which later gems and SQL can't reference. The value is still
matched as written (region = ''). A value that really is "empty" keeps its name and the empty one becomes empty_2.

The names are read by running the rendered SQL on DuckDB; the other warehouses' SQL is checked as text.
"""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "channel", "dataType": "String"}, {"name": "region", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]
ROWS = [("web", "", 1000), ("web", "East", 100), ("store", "East", 300), ("web", None, 700)]


@pytest.fixture()
def con():
    duckdb = pytest.importorskip("duckdb")
    c = duckdb.connect()
    c.execute("CREATE TABLE in0 (channel VARCHAR, region VARCHAR, amount INTEGER)")
    c.executemany("INSERT INTO in0 VALUES (?, ?, ?)", ROWS)
    return c


def _args(columns, values=None, output=None):
    return (["in0"], SCHEMA, [pc.x("channel")], columns, values or [pc.calc("sum", "amount")], [], ", ",
            output if output is not None else {})


def _run(con, columns, values=None, output=None):
    sql = render("duckdb", _args(columns, values, output), run_query=lambda q: con.execute(q).fetchall())
    cur = con.execute(sql)
    names = [c[0] for c in cur.description]
    return sql, names, {r[0]: dict(zip(names, r)) for r in cur.fetchall()}


def _values(*raw):
    return lambda q: [["~" + r] for r in raw]  # pivot_read_values marks each value with ~


# ---------------------------------------------------------------------------------------- the ticket's settings

def test_all_values_names_the_empty_value_empty(con):
    """Rows channel, Columns region (All values), Values Sum of amount: the '' column is named empty."""
    sql, names, rows = _run(con, [pc.all_values("region")])
    assert "" not in names, (sql, names)
    assert names[:3] == ["channel", "empty", "East"], (sql, names)
    assert rows["web"]["empty"] == 1000, (sql, rows)
    assert "region = ''" in sql, sql


@pytest.mark.parametrize("dialect, written", [("databricks", "`empty`"), ("bigquery", "`empty`"),
                                              ("snowflake", "EMPTY")])
def test_every_warehouse_names_the_empty_value(dialect, written):
    sql = render(dialect, _args([pc.all_values("region")]), run_query=_values("", "East"))
    assert "AS ``" not in sql and 'AS ""' not in sql, sql
    assert " AS " + written + "," in sql, sql


@pytest.mark.parametrize("output", [{"grandTotals": False}, {"grandTotals": True}],
                         ids=["native_pivot", "conditional_aggregation"])
def test_a_fixed_empty_value_is_named_empty(con, output):
    sql, names, rows = _run(con, [pc.fixed("region", "", "East")], output=output)
    assert "" not in names, (sql, names)
    assert rows["web"]["empty"] == 1000 and rows["web"]["East"] == 100, (sql, rows)


def test_a_fixed_empty_value_with_an_alias_keeps_the_alias(con):
    sql, names, rows = _run(con, [pc.fixed("region", pc.x("", alias="blank"), "East")], output={"grandTotals": False})
    assert rows["web"]["blank"] == 1000, (sql, names)


# ---------------------------------------------------------------------------------------- other name settings

def test_two_calculations_name_the_empty_value(con):
    sql, names, _ = _run(con, [pc.all_values("region")], values=[pc.calc("sum", "amount"), pc.calc("max", "amount")])
    assert "empty_sum(amount)" in names and "empty_max(amount)" in names, (sql, names)


def test_value_then_calculation_names_the_empty_value(con):
    sql, names, _ = _run(con, [pc.all_values("region")], output={"columnNames": "value_calc"})
    assert "empty - Sum of amount" in names, (sql, names)


def test_a_real_empty_value_keeps_its_name(con):
    con.execute("INSERT INTO in0 VALUES ('web', 'empty', 5)")
    sql, names, rows = _run(con, [pc.all_values("region")])
    assert rows["web"]["empty"] == 5 and rows["web"]["empty_2"] == 1000, (sql, rows)


@pytest.mark.parametrize("output", [{"grandTotals": False}, {"grandTotals": True}],
                         ids=["native_pivot", "conditional_aggregation"])
def test_a_real_fixed_empty_value_keeps_its_name(con, output):
    con.execute("INSERT INTO in0 VALUES ('web', 'empty', 5)")
    sql, names, rows = _run(con, [pc.fixed("region", "", "empty")], output=output)
    assert rows["web"]["empty"] == 5 and rows["web"]["empty_2"] == 1000, (sql, rows)


def test_native_pivot_stays_native_and_keeps_the_other_names():
    """A migrated Pivot (fixed values, no totals) keeps native PIVOT; the '' value is written AS empty."""
    sql = render("databricks", _args([pc.fixed("region", "", "East")],
                                      values=[pc.calc("sum", "amount"), pc.calc("max", "amount")],
                                      output={"grandTotals": False}))
    assert " PIVOT" in sql and "'' AS empty" in sql, sql
