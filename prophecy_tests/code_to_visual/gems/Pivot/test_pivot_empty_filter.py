"""A filter just added in the dialog has no values yet ("Pick values"). It keeps every row, as if it were not there:
the macro must not write `col IN ()`, which every warehouse rejects (Databricks: EMPTY_IN_PREDICATE), and auto-run
renders the gem before the user picks a value."""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "state", "dataType": "String"}, {"name": "city", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]


def args(filters, columns=None):
    return (["in0"], SCHEMA, [pc.x("state")], columns or [pc.fixed("city", "Boston", "Chicago")],
            [pc.calc("sum", "amount")], filters, ", ", {})


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake", "duckdb"])
@pytest.mark.parametrize("values", [[], None])
def test_filter_without_values_writes_no_in_list(dialect, values):
    with_empty = render(dialect, args([{"column": pc.x("state"), "values": values}]))
    assert "IN ()" not in with_empty, with_empty
    assert with_empty == render(dialect, args([])), with_empty


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake", "duckdb"])
def test_empty_filter_is_skipped_next_to_a_picked_one(dialect):
    sql = render(dialect, args([{"column": pc.x("state"), "values": []},
                                {"column": pc.x("city"), "values": ["Boston"]}]))
    assert "IN ()" not in sql, sql
    assert sql == render(dialect, args([{"column": pc.x("city"), "values": ["Boston"]}])), sql


def test_empty_filter_keeps_every_row_on_duckdb():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES ('MA', 'Boston', 5), ('IL', 'Chicago', 7), "
                "('TX', 'Austin', 3)) AS t(state, city, amount)")
    with_empty = sorted(con.execute(render("duckdb", args([{"column": pc.x("state"), "values": []}]))).fetchall(),
                        key=str)
    without = sorted(con.execute(render("duckdb", args([]))).fetchall(), key=str)
    assert with_empty == without and len(without) > 0, (with_empty, without)


def test_empty_filter_with_all_values_columns_on_duckdb():
    """With an "All values" Columns field the filters also go into the query that reads the values."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES ('MA', 'Boston', 5), ('IL', 'Chicago', 7)) "
                "AS t(state, city, amount)")
    seen = []

    def run_query(sql):
        seen.append(sql)
        return con.execute(sql).fetchall()
    sql = render("duckdb", args([{"column": pc.x("state"), "values": []}], columns=[pc.all_values("city")]),
                 run_query=run_query)
    assert all("IN ()" not in q for q in seen + [sql]), (seen, sql)
    assert len(con.execute(sql).fetchall()) == 3  # MA, IL and the grand total
