"""Pivot with grand totals: the Grand total row is last and the groups come in ascending order of the Rows values
(as grouped, so numbers sort as numbers), NULL groups after the others. The grouped query also selects hidden sort
columns, and an outer query orders by them and drops them, so the output columns stay as they were. Runs on DuckDB;
the same cases were run by hand on Databricks, Snowflake and BigQuery."""
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

# group values whose arrival order is neither sorted nor the text order (9 < 10 < 100), plus a NULL group
ROWS = [(10, "Q1", 1), (9, "Q2", 2), (100, "Q1", 3), (None, "Q1", 4), (9, "Q1", 5), (10, "Q2", 6)]
SCHEMA = [{"name": "k", "dataType": "Integer"}, {"name": "quarter", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]


def _sql(dialect, rows, output, schema=SCHEMA, values=None):
    return render(dialect, (["in0"], schema, rows, [pc.fixed("quarter", "Q1", "Q2")],
                            values or [pc.calc("sum", "amount")], [], ", ", output))


def _run(rows, output, values=None):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 (k INTEGER, quarter VARCHAR, amount INTEGER)")
    con.executemany("INSERT INTO in0 VALUES (?, ?, ?)", ROWS)
    sql = _sql("duckdb", rows, output, values=values)
    cur = con.execute(sql)
    return sql, [(c[0], str(c[1])) for c in cur.description], cur.fetchall()


def test_grand_total_is_last_and_groups_ascend():
    sql, cols, got = _run([pc.x("k")], {"grandTotals": True})
    assert [c[0] for c in cols] == ["k", "Q1", "Q2"], sql
    assert [r[0] for r in got] == ["9", "10", "100", None, "Grand total"], sql
    assert got[-1][1:] == (13, 8)


def test_every_rows_field_orders_the_groups():
    sql, cols, got = _run([pc.x("quarter", "q"), pc.x("k")], {"grandTotals": True})
    assert [c[0] for c in cols] == ["q", "k", "Q1", "Q2"], sql
    assert [(r[0], r[1]) for r in got] == [("Q1", 9), ("Q1", 10), ("Q1", 100), ("Q1", None), ("Q2", 9),
                                           ("Q2", 10), ("Grand total", None)], sql


@pytest.mark.parametrize("rows, expected", [
    ([pc.x("k * 2", "k")], ["18", "20", "200", None, "Grand total"]),  # reuses the input name
    ([pc.x("k * -1", "neg")], ["-100", "-10", "-9", None, "Grand total"]),
])
def test_a_rows_expression_is_ordered_by_its_value(rows, expected):
    sql, _, got = _run(rows, {"grandTotals": True})
    assert [r[0] for r in got] == expected, sql


@pytest.mark.parametrize("output, values", [
    ({"grandTotals": True}, None),
    ({"grandTotals": True, "emptyCells": "zero"}, None),
    ({"grandTotals": True}, [pc.calc("pctCol", "amount"), pc.calc("count", "amount")]),
])
def test_the_output_columns_are_those_of_the_grouped_query(output, values):
    """Names, order and types as the grouped query alone gives them (what the macro wrote before the ordering)."""
    duckdb = pytest.importorskip("duckdb")
    sql, cols, _ = _run([pc.x("k")], output, values)
    grouped = sql[sql.index("FROM (") + 6:sql.rindex(") AS pivot_grouped")]
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 (k INTEGER, quarter VARCHAR, amount INTEGER)")
    inner = [(c[0], str(c[1])) for c in con.execute(grouped).description]
    assert cols == [c for c in inner if not c[0].startswith("prophecy_pivot_")], sql


@pytest.mark.parametrize("dialect, drop", [("databricks", "EXCEPT"), ("bigquery", "EXCEPT"),
                                           ("snowflake", "EXCLUDE"), ("duckdb", "EXCLUDE")])
def test_the_sort_columns_are_dropped_in_each_dialect(dialect, drop):
    sql = render(dialect, (["in0"], pc.schema(dialect), [pc.x("region"), pc.x("upper(product)", "product")],
                           [pc.fixed("quarter", "Q1")], [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    hidden = "prophecy_pivot_total, prophecy_pivot_row_1, prophecy_pivot_row_2"
    assert sql.startswith(f"SELECT * {drop} ({hidden}) FROM (SELECT "), sql
    assert sql.endswith(") AS pivot_grouped ORDER BY prophecy_pivot_total ASC NULLS LAST, prophecy_pivot_row_1 ASC"
                        " NULLS LAST, prophecy_pivot_row_2 ASC NULLS LAST"), sql


def test_the_sort_column_names_dont_clash_with_an_input_or_output_name():
    schema = SCHEMA + [{"name": "prophecy_pivot_total", "dataType": "Integer"}]
    sql = _sql("databricks", [pc.x("k")], {"grandTotals": True}, schema=schema)
    assert "SELECT * EXCEPT (prophecy_pivot_x_total, prophecy_pivot_x_row_1) FROM (" in sql, sql
    sql = _sql("databricks", [pc.x("k", "prophecy_pivot_row_1")], {"grandTotals": True})
    assert "EXCEPT (prophecy_pivot_x_total, prophecy_pivot_x_row_1)" in sql, sql


def test_without_grand_totals_the_query_is_unchanged():
    sql = _sql("duckdb", [pc.x("k")], {"grandTotals": False, "emptyCells": "zero"})
    assert "ORDER BY" not in sql and "prophecy_pivot_" not in sql and sql.endswith(" FROM in0 GROUP BY k"), sql


def test_bigquery_reads_a_first_rows_expression_with_any_value():
    """BigQuery matches a grouped expression only as a whole SELECT item: inside the Grand total CASE it failed with
    "neither grouped nor aggregated". The SQL was run on BigQuery."""
    sql = render("bigquery", (["in0"], pc.schema("bigquery"), [pc.x("upper(region)", "region")],
                              [pc.fixed("quarter", "Q1")], [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    assert ("SELECT CASE WHEN GROUPING(upper(region)) = 1 THEN 'Grand total' ELSE CAST(ANY_VALUE(upper(region)) AS"
            " STRING) END AS region, ") in sql, sql
    assert ", upper(region) AS prophecy_pivot_row_1 FROM in0 " in sql, sql


@pytest.mark.parametrize("dialect", ["databricks", "snowflake", "duckdb"])
def test_other_engines_dont_wrap_a_rows_expression_in_any_value(dialect):
    sql = render(dialect, (["in0"], pc.schema(dialect), [pc.x("upper(region)", "region")],
                           [pc.fixed("quarter", "Q1")], [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    assert "ANY_VALUE" not in sql, sql
