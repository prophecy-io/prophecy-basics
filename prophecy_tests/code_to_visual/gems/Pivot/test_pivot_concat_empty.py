"""Concatenation of: a cell with no values (no input rows for the combination, or only NULLs) is NULL, as Sum of and
Min of give, not ''. Databricks CONCAT_WS(sep, COLLECT_LIST(...)) and Snowflake LISTAGG return '' over no values;
BigQuery and DuckDB STRING_AGG already return NULL. A real empty text value still concatenates to ''.

The DuckDB test runs here; ``warehouse_sql`` gives the same query for the QA warehouses, run by hand."""
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "region", "dataType": "String"}, {"name": "quarter", "dataType": "String"},
          {"name": "product", "dataType": "String"}]
# Alpha has no Q2 row; Nul's only Q2 product is NULL; Emp's only Q2 product is ''.
ROWS = [("East", "Q1", "Apple"), ("East", "Q2", "Cherry"), ("East", "Q2", "Apple"), ("Alpha", "Q1", "Apple"),
        ("Nul", "Q2", None), ("Emp", "Q2", "")]


def args(output=None):
    return (["in0"], SCHEMA, [pc.x("region")], [pc.fixed("quarter", "Q1", "Q2")], [pc.calc("concat", "product")],
            [], ", ", output if output is not None else {"grandTotals": True})


def input_sql(dialect):
    selects = []
    for region, quarter, product in ROWS:
        p = "CAST(NULL AS " + ("STRING" if dialect in ("databricks", "bigquery") else "VARCHAR") + ")" \
            if product is None else pc.string_literal(dialect, product)
        selects.append(f"SELECT {pc.string_literal(dialect, region)} AS region, "
                       f"{pc.string_literal(dialect, quarter)} AS quarter, {p} AS product")
    return " UNION ALL ".join(selects)


def warehouse_sql(dialect, output=None):
    return "WITH in0 AS (" + input_sql(dialect) + ") " + render(dialect, args(output))


@pytest.mark.parametrize("dialect", ["databricks", "snowflake"])
def test_concat_cell_is_guarded_where_the_warehouse_gives_empty_text(dialect):
    sql = render(dialect, args())
    assert "CASE WHEN COUNT(CASE WHEN quarter = 'Q2' THEN product END) > 0 THEN " in sql


def _cells(output):
    duckdb = pytest.importorskip("duckdb")
    rows = duckdb.connect().execute(warehouse_sql("duckdb", output)).fetchall()
    return {r[0]: r[1:] for r in rows}


def test_a_cell_with_no_values_is_null_and_an_empty_value_stays_empty_text():
    cells = _cells({"grandTotals": True})
    assert cells["Alpha"] == ("Apple", None)
    assert cells["Nul"] == (None, None)
    assert cells["Emp"] == (None, "")


def test_show_a_value_still_fills_the_empty_cells():
    cells = _cells({"grandTotals": False, "emptyCells": "value", "emptyValue": "-"})
    assert cells["Alpha"] == ("Apple", "-")
    assert cells["Nul"] == ("-", "-")
