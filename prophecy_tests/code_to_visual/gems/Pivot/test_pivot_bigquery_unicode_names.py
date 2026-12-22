"""BigQuery Automatic names keep the letters of every script: 大阪 names its column 大阪 (as BigQuery's native PIVOT
does), not col, and München is München, not M_nchen. Before, every value with no ASCII letters became col, col_2, ...
in sort order, so a new value in the data moved col to another value with no error.

The names are read from the rendered SQL; the same SQL was run on BigQuery (CREATE TABLE AS) when this was written.
"""
import os
import re
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pivot_cases as pc  # noqa: E402
from pivot_render import render  # noqa: E402

SCHEMA = [{"name": "id", "dataType": "Integer"}, {"name": "region", "dataType": "String"},
          {"name": "amount", "dataType": "Integer"}]


def names(sql):
    return re.findall(r" AS `((?:[^`\\]|\\.)*)`", sql)


def render_all_values(values_found, values):
    return render("bigquery", [["in0"], SCHEMA, [], [pc.all_values("region")], values],
                  run_query=lambda q: [("~" + v,) for v in values_found])


def test_non_ascii_values_keep_their_names():
    sql = render_all_values(["East", "München", "大阪", "東京"], [pc.calc("sum", "amount")])
    assert names(sql) == ["East", "München", "大阪", "東京"], sql
    assert "region = '大阪' THEN amount END) AS `大阪`" in sql


def test_a_new_value_does_not_move_a_name_to_other_data():
    before = render_all_values(["East", "大阪", "東京"], [pc.calc("sum", "amount")])
    # the report's case: an empty value ('') sorts first and has no letters of its own
    after = render_all_values(["", "Ω", "East", "大阪", "東京"], [pc.calc("sum", "amount")])
    for value in ["大阪", "東京"]:
        cell = f"region = '{value}' THEN amount END) AS `{value}`"
        assert cell in before and cell in after, (before, after)


def test_non_ascii_values_with_two_calculations():
    sql = render_all_values(["大阪"], [pc.calc("sum", "amount"), pc.calc("max", "amount")])
    assert names(sql) == ["sum_amount_大阪", "max_amount_大阪"], sql


def test_fixed_non_ascii_values_keep_their_names():
    sql = render("bigquery", [["in0"], SCHEMA, [pc.x("id")], [pc.fixed("region", "東京", "São Paulo")],
                              [pc.calc("sum", "amount")]])
    assert names(sql) == ["東京", "São_Paulo"], sql


@pytest.mark.parametrize("value,expected", [
    # ASCII names are unchanged: spaces and punctuation still become '_', a leading digit gets '_'
    ("New York", "New_York"), ("a-b", "a_b"), ("1x", "_1x"),
    # characters BigQuery can't store in a column name (・, emoji) still become '_' or are left out
    ("東京・大阪", "東京_大阪"), ("a😀", "a"),
])
def test_other_characters_are_still_replaced(value, expected):
    sql = render_all_values([value], [pc.calc("sum", "amount")])
    assert names(sql) == [expected], sql


def test_other_warehouses_are_unchanged():
    for d, alias in [("databricks", " AS `大阪`"), ("duckdb", ' AS "大阪"'), ("snowflake", ' AS "大阪"')]:
        sql = render(d, [["in0"], SCHEMA, [], [pc.fixed("region", "大阪")], [pc.calc("sum", "amount")]])
        assert sql.endswith(alias + " FROM in0") or alias + "," in sql or alias + " " in sql, (d, sql)


def test_safe_names_option_stays_ascii():
    """"Safe names" asks for plain ASCII names, so it still drops non-ASCII letters (unchanged by this fix)."""
    sql = render("bigquery", [["in0"], SCHEMA, [], [pc.fixed("region", "大阪", "München")],
                              [pc.calc("sum", "amount")], [], ", ", {"safeNames": True}])
    assert names(sql) == ["col", "M_nchen"], sql
