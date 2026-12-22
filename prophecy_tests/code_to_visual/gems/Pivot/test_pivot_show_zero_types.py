"""Empty cells "Show 0" fills only cells 0 is a value of: Min/Max/First/Last of a date, timestamp or boolean column
stay empty instead of writing COALESCE(<date>, 0), which the warehouse rejects (DATATYPE_MISMATCH on Databricks)."""
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "channel", "dataType": "String"}, {"name": "region", "dataType": "String"},
          {"name": "order_amount", "dataType": "Integer"}, {"name": "order_date", "dataType": "Date"},
          {"name": "order_ts", "dataType": "Timestamp"}, {"name": "is_vip", "dataType": "Boolean"},
          {"name": "note", "dataType": "String"}]
DIALECTS = ["databricks", "bigquery", "snowflake", "duckdb"]


def args(values, output=None):
    return (["in0"], SCHEMA, [pc.x("channel")], [pc.fixed("region", "East", "North")], values, [], ", ",
            {"grandTotals": False, "emptyCells": "zero", **(output or {})})


def zero_filled(sql):
    return re.findall(r"COALESCE\((.*?), 0\)", sql, re.S)


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("calc", ["min", "max"])
@pytest.mark.parametrize("column", ["order_date", "order_ts", "is_vip"])
def test_show_zero_leaves_non_numeric_cells_empty(dialect, calc, column):
    sql = render(dialect, args([pc.calc(calc, column)]))
    assert "COALESCE" not in sql.upper(), sql


@pytest.mark.parametrize("dialect", DIALECTS)
def test_show_zero_still_fills_numbers_and_text(dialect):
    sql = render(dialect, args([pc.calc("sum", "order_amount"), pc.calc("min", "order_date"), pc.calc("min", "note")]))
    assert len(zero_filled(sql)) == 2, sql  # sum per region; the date cells are left alone
    assert "COALESCE(MIN(" in sql.upper() and "'0')" in sql, sql  # text min gets the text '0'


def test_first_of_date_on_databricks():
    sql = render("databricks", args([pc.calc("first", "order_date")]))
    assert "COALESCE" not in sql.upper(), sql


def test_ticket_case_runs_on_duckdb():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE in0 AS SELECT * FROM (VALUES "
                "('web', 'East', 100, DATE '2025-01-15', TIMESTAMP '2025-01-15 10:00:00', true, 'a'), "
                "('store', 'North', 800, DATE '2025-01-15', TIMESTAMP '2025-01-15 10:00:00', false, 'f')) "
                "AS t(channel, region, order_amount, order_date, order_ts, is_vip, note)")
    sql = render("duckdb", args([pc.calc("sum", "order_amount"), pc.calc("min", "order_date")]))
    rows = {r[0]: r[1:] for r in con.execute(sql).fetchall()}
    import datetime
    d = datetime.date(2025, 1, 15)
    assert rows["web"] == (100, d, 0, None), (sql, rows)
    assert rows["store"] == (0, None, 800, d), (sql, rows)
