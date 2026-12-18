"""A filter value picked from Fetch values on a `date` column arrives as a timestamp (2025-08-14T00:00:00Z); the
macro writes it as a plain DATE literal, which every warehouse accepts (BigQuery rejects the timestamp form)."""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "region", "dataType": "String"}, {"name": "quarter", "dataType": "String"},
          {"name": "order_date", "dataType": "Date"}, {"name": "amount", "dataType": "Integer"}]


def args(values):
    return (["in0"], SCHEMA, [pc.x("region")], [pc.fixed("quarter", "Q1", "Q2")], [pc.calc("sum", "amount")],
            [{"column": pc.x("order_date"), "values": values}], ", ", {"grandTotals": False})


@pytest.mark.parametrize("dialect", ["databricks", "bigquery", "snowflake", "duckdb"])
@pytest.mark.parametrize("raw", ["2025-08-14T00:00:00Z", "2025-08-14 00:00:00", "2025-08-14"])
def test_date_filter_value_is_a_plain_date_literal(dialect, raw):
    sql = render(dialect, args([raw]))
    assert "DATE '2025-08-14'" in sql, sql
    assert "T00:00" not in sql and "00:00:00" not in sql, sql


def test_date_filter_from_fetched_values_runs_on_duckdb():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES ('east', 'Q1', DATE '2025-08-14', 5), "
                "('east', 'Q2', DATE '2025-08-15', 7), ('west', 'Q1', DATE '2025-08-14', 3)) "
                "AS t(region, quarter, order_date, amount)")
    sql = render("duckdb", args(["2025-08-14T00:00:00Z"]))
    rows = sorted(con.execute(sql).fetchall())
    assert rows == [("east", 5, None), ("west", 3, None)], (sql, rows)
