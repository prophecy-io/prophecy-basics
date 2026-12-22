"""A custom calculation's column is split by column (CASE WHEN <cell> THEN units END) only where it is code: the same
word inside a string literal or a comment is left as written (MIN(CONCAT('units:', units)) used to become
CONCAT('CASE WHEN region = '02024' THEN units END:', ...), a syntax error)."""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import CompilerError, render, render_code  # noqa: E402

DIALECTS = ["databricks", "bigquery", "snowflake", "duckdb"]


def substitute(dialect, expression, column="units"):
    return render_code(dialect, "{{ prophecy_basics.pivot_substitute(d, e, c, \"region = '02024'\") }}",
                       extra={"d": dialect, "e": expression, "c": column})


W = "CASE WHEN region = '02024' THEN units END"


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("expression, expected", [
    ("MIN(CONCAT('units:', units))", f"MIN(CONCAT('units:', {W}))"),
    ("MIN(CONCAT('O''Brien units', units))", f"MIN(CONCAT('O''Brien units', {W}))"),
    ("SUM(units) -- units, don't split", f"SUM({W}) -- units, don't split"),
    ("SUM(units) /* units */ + 0", f"SUM({W}) /* units */ + 0"),
    ("SUM(units) + SUM(in0.units)", f"SUM({W}) + SUM(CASE WHEN region = '02024' THEN in0.units END)"),
])
def test_text_in_literals_and_comments_is_left_as_written(dialect, expression, expected):
    assert substitute(dialect, expression) == expected


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake"])
def test_backslash_escaped_quote_stays_inside_the_literal(dialect):
    assert substitute(dialect, "MIN(CONCAT('it\\'s units', units))") == f"MIN(CONCAT('it\\'s units', {W}))"


@pytest.mark.parametrize("dialect", ["databricks", "bigquery"])
def test_double_quotes_are_a_string_on_databricks_and_bigquery(dialect):
    assert substitute(dialect, 'MIN(CONCAT("units:", units))') == f'MIN(CONCAT("units:", {W}))'


@pytest.mark.parametrize("dialect", ["snowflake", "duckdb"])
def test_double_quotes_are_the_column_on_snowflake_and_duckdb(dialect):
    assert substitute(dialect, 'SUM("units")') == "SUM(CASE WHEN region = '02024' THEN \"units\" END)"


@pytest.mark.parametrize("dialect", ["databricks", "bigquery"])
def test_backtick_column_with_an_apostrophe_is_still_split(dialect):
    out = substitute(dialect, "MIN(CONCAT('x', `o'units`))", column="`o'units`")
    assert out == "MIN(CONCAT('x', CASE WHEN region = '02024' THEN `o'units` END))"


@pytest.mark.parametrize("dialect", DIALECTS)
def test_column_only_in_a_literal_asks_for_the_column(dialect):
    with pytest.raises(CompilerError, match="use units in the custom calculation"):
        render(dialect, (["in0"], SCHEMA, [pc.x("channel")], [pc.fixed("region", "East")],
                         [pc.calc("custom", "units", None, "MIN(CONCAT('units:', 1))")], [], ", ",
                         {"grandTotals": False}),
               macro_files=("Pivot.sql", "prophecy_gem_config_error.sql"))


SCHEMA = [{"name": "channel", "dataType": "String"}, {"name": "region", "dataType": "String"},
          {"name": "units", "dataType": "Integer"}]


def test_the_tickets_pivot_runs_on_duckdb():
    # 'units:' || units rather than CONCAT, which on DuckDB reads NULL as '' and would hide the split.
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES ('web', '02024', 1), ('web', '2024', 6), "
                "('store', 'East', 3), ('web', 'East', 2)) AS t(channel, region, units)")
    sql = render("duckdb", (["in0"], SCHEMA, [pc.x("channel")], [pc.fixed("region", "02024", "2024", "East")],
                            [pc.calc("custom", "units", None, "MIN('units:' || units)")], [], ", ",
                            {"grandTotals": False}))
    assert "'units:' || CASE WHEN" in sql, sql
    rows = sorted(con.execute(sql).fetchall())
    assert rows == [("store", None, None, "units:3"), ("web", "units:1", "units:6", "units:2")], (sql, rows)
