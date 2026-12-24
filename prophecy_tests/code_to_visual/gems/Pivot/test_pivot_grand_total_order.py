"""Pivot with grand totals: the Grand total row is last and the groups come in ascending order of the Rows fields
(as grouped, so numbers sort as numbers), and the output columns are the same as without the ordering. Runs on
DuckDB; the same SQL shape was run by hand on Databricks, Snowflake and BigQuery."""
import os
import sys

import pytest

duckdb = pytest.importorskip("duckdb")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

# group values whose arrival order is neither sorted nor the text order (9 < 10 < 100), plus a NULL group
ROWS = [(10, "Q1", 1), (9, "Q2", 2), (100, "Q1", 3), (None, "Q1", 4), (9, "Q1", 5), (10, "Q2", 6)]
SCHEMA = [{"name": "k", "dataType": "Integer"}, {"name": "quarter", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]


def _run(rows, output):
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 (k INTEGER, quarter VARCHAR, amount INTEGER)")
    con.executemany("INSERT INTO in0 VALUES (?, ?, ?)", ROWS)
    sql = render("duckdb", (["in0"], SCHEMA, rows, [pc.fixed("quarter", "Q1", "Q2")], [pc.calc("sum", "amount")],
                            [], ", ", output))
    cur = con.execute(sql)
    return sql, [c[0] for c in cur.description], cur.fetchall()


def test_grand_total_is_last_and_groups_ascend():
    sql, cols, got = _run([pc.x("k")], {"grandTotals": True})
    assert cols == ["k", "Q1", "Q2"], sql
    assert [r[0] for r in got] == ["9", "10", "100", None, "Grand total"], sql
    assert got[-1][1:] == (13, 8)


def test_every_rows_field_orders_the_groups():
    sql, cols, got = _run([pc.x("quarter", "q"), pc.x("k")], {"grandTotals": True})
    assert cols[:2] == ["q", "k"] and not any(c.startswith("prophecy_pivot_") for c in cols), sql
    assert [(r[0], r[1]) for r in got] == [("Q1", 9), ("Q1", 10), ("Q1", 100), ("Q1", None), ("Q2", 9),
                                           ("Q2", 10), ("Grand total", None)], sql


@pytest.mark.parametrize("dialect, drop", [("databricks", "EXCEPT"), ("bigquery", "EXCEPT"),
                                           ("snowflake", "EXCLUDE"), ("duckdb", "EXCLUDE")])
def test_the_sort_columns_are_dropped_in_each_dialect(dialect, drop):
    sql = render(dialect, (["in0"], pc.schema(dialect), [pc.x("region")], [pc.fixed("quarter", "Q1")],
                           [pc.calc("sum", "amount")], [], ", ", {"grandTotals": True}))
    assert sql.startswith(f"SELECT * {drop} (prophecy_pivot_total_, prophecy_pivot_sort_1_) FROM (SELECT "), sql
    assert sql.endswith(") AS pivot_grouped ORDER BY prophecy_pivot_total_, prophecy_pivot_sort_1_ ASC NULLS LAST"), sql


def test_without_grand_totals_the_query_is_unchanged():
    sql, _, _ = _run([pc.x("k")], {"grandTotals": False, "emptyCells": "zero"})
    assert "ORDER BY" not in sql and "prophecy_pivot_" not in sql, sql
