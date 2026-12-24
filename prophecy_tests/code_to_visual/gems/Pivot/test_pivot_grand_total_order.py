"""Pivot with grand totals: the Grand total row is last and the groups come in ascending order of the Rows fields
(as grouped, so numbers sort as numbers). The ORDER BY qualifies plain Rows columns with the input, so they can't
resolve to the output column of the same name. Runs on DuckDB; the same SQL was run by hand on Databricks,
Snowflake and BigQuery."""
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


def _sql(dialect, rows, output, relation="in0", schema=SCHEMA):
    return render(dialect, ([relation], schema, rows, [pc.fixed("quarter", "Q1", "Q2")], [pc.calc("sum", "amount")],
                            [], ", ", output))


def _run(rows, output):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 (k INTEGER, quarter VARCHAR, amount INTEGER)")
    con.executemany("INSERT INTO in0 VALUES (?, ?, ?)", ROWS)
    sql = _sql("duckdb", rows, output)
    cur = con.execute(sql)
    return sql, [c[0] for c in cur.description], cur.fetchall()


def test_grand_total_is_last_and_groups_ascend():
    sql, cols, got = _run([pc.x("k")], {"grandTotals": True})
    assert cols == ["k", "Q1", "Q2"], sql
    assert [r[0] for r in got] == ["9", "10", "100", None, "Grand total"], sql
    assert got[-1][1:] == (13, 8)


def test_every_rows_field_orders_the_groups():
    sql, cols, got = _run([pc.x("quarter", "q"), pc.x("k")], {"grandTotals": True})
    assert cols == ["q", "k", "Q1", "Q2"], sql
    assert [(r[0], r[1]) for r in got] == [("Q1", 9), ("Q1", 10), ("Q1", 100), ("Q1", None), ("Q2", 9),
                                           ("Q2", 10), ("Grand total", None)], sql


def test_a_rows_expression_is_ordered_on_duckdb():
    sql, cols, got = _run([pc.x("k * 2", "k")], {"grandTotals": True})
    assert [r[0] for r in got] == ["18", "20", "200", None, "Grand total"], sql


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake", "duckdb"])
def test_the_order_by_qualifies_plain_rows_with_the_input(dialect):
    rows = [pc.x("region"), pc.x("year")]
    sql = render(dialect, (["in0"], pc.schema(dialect), rows, [pc.fixed("quarter", "Q1")],
                           [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    assert sql.endswith(" FROM in0 GROUP BY GROUPING SETS ((" + ("in0.region, in0.year" if dialect == "bigquery"
                        else "region, year") + "), ()) ORDER BY GROUPING(in0.region), in0.region ASC NULLS LAST,"
                        " in0.year ASC NULLS LAST"), sql


def test_a_relation_that_cant_qualify_a_column_gets_an_alias():
    sql = _sql("databricks", [pc.x("k")], {"grandTotals": True}, relation="cat.sch.orders")
    assert " FROM cat.sch.orders AS pivot_input GROUP BY GROUPING SETS ((k), ())" in sql, sql
    assert sql.endswith(" ORDER BY GROUPING(pivot_input.k), pivot_input.k ASC NULLS LAST"), sql


def test_databricks_leaves_the_order_to_the_engine_with_a_rows_expression():
    """Databricks resolves the names in an ORDER BY expression to the output columns and refuses them qualified
    (GROUPING_COLUMN_MISMATCH / UNRESOLVED_COLUMN), so no ORDER BY there, as before."""
    sql = _sql("databricks", [pc.x("upper(quarter)", "quarter")], {"grandTotals": True})
    assert "ORDER BY" not in sql and sql.endswith("GROUP BY GROUPING SETS ((upper(quarter)), ())"), sql


def test_without_grand_totals_the_query_is_unchanged():
    sql = _sql("duckdb", [pc.x("k")], {"grandTotals": False, "emptyCells": "zero"})
    assert "ORDER BY" not in sql and "pivot_input" not in sql and sql.endswith(" FROM in0 GROUP BY k"), sql


def _bigquery(rows):
    return render("bigquery", (["in0"], pc.schema("bigquery"), rows, [pc.fixed("quarter", "Q1", "Q2")],
                               [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))


def test_bigquery_reads_a_first_rows_expression_with_any_value():
    """BigQuery matches a grouped expression only as a whole SELECT item: inside the Grand total CASE it failed with
    "neither grouped nor aggregated". The SQL below was run on BigQuery."""
    sql = _bigquery([pc.x("upper(region)", "region_up")])
    assert sql.startswith("SELECT CASE WHEN GROUPING(upper(region)) = 1 THEN 'Grand total' ELSE"
                          " CAST(ANY_VALUE(upper(region)) AS STRING) END AS region_up, "), sql
    assert sql.endswith(" GROUP BY GROUPING SETS ((upper(region)), ())"
                        " ORDER BY GROUPING(upper(region)), upper(region) ASC NULLS LAST"), sql


@pytest.mark.parametrize("rows", [
    [pc.x("upper(region)", "region")],  # the output column `region` is the aggregated Grand total CASE
    [pc.x("region"), pc.x("amount * -1", "amount")],  # would order by the output, amount * -1 * -1
    [pc.x("upper(product)", "region"), pc.x("upper(`region`)", "reg")],
])
def test_bigquery_leaves_the_order_to_the_engine_when_a_rows_expression_names_an_output_column(rows):
    """BigQuery resolves a bare name in an ORDER BY expression to the output column of that name first: an error
    (an aggregate of an aggregate) or a silently wrong order, so no ORDER BY there."""
    sql = _bigquery(rows)
    assert "ORDER BY" not in sql and sql.endswith("), ())"), sql


def test_bigquery_keeps_the_order_when_a_name_is_only_in_a_string_or_a_function():
    sql = _bigquery([pc.x("concat(product, 'region')", "label")])
    assert sql.endswith(" ORDER BY GROUPING(concat(product, 'region')), concat(product, 'region') ASC NULLS LAST"), sql


@pytest.mark.parametrize("dialect", ["databricks", "snowflake", "duckdb"])
def test_other_engines_dont_wrap_a_rows_expression_in_any_value(dialect):
    sql = render(dialect, (["in0"], pc.schema(dialect), [pc.x("upper(region)", "region")],
                           [pc.fixed("quarter", "Q1")], [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    assert "ANY_VALUE" not in sql, sql
