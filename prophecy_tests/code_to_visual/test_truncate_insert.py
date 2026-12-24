"""The truncate_insert materialization names the columns it inserts into.

Only its column check is rendered here, with the two dbt calls it makes (the table's columns and the model's columns)
replaced by lists. `materialization` is a dbt tag that plain Jinja2 cannot read.
"""
import types
from pathlib import Path

import jinja2
import pytest

SOURCE = (Path(__file__).resolve().parents[2] / "macros" / "truncate_insert.sql").read_text()
QUOTES = {"databricks": "`", "bigquery": "`", "snowflake": '"', "duckdb": '"'}


class CompilerError(Exception):
    pass


def insert_columns(table, model, warehouse="databricks"):
    returned = []
    quote = QUOTES[warehouse]

    def raise_compiler_error(message):
        raise CompilerError(message)

    context = {
        "adapter": types.SimpleNamespace(
            get_columns_in_relation=lambda relation: [types.SimpleNamespace(name=name) for name in table],
            quote=lambda name: f"{quote}{name}{quote}",
        ),
        "get_columns_in_query": lambda sql: model,
        "exceptions": types.SimpleNamespace(raise_compiler_error=raise_compiler_error),
        "return": lambda value: returned.append(value) or "",
    }
    macro = SOURCE[SOURCE.index("{% macro truncate_insert_columns("):SOURCE.index("{% macro prophecy_truncate_relation(")]
    env = jinja2.Environment(extensions=["jinja2.ext.do"], undefined=jinja2.StrictUndefined)
    env.from_string(macro).make_module(context).truncate_insert_columns("db.t", "select 1")
    return returned[0]


@pytest.mark.parametrize("warehouse, expected", [
    ("databricks", ["`total`", "`id`", "`plan `"]),
    ("bigquery", ["`total`", "`id`", "`plan `"]),
    ("snowflake", ['"total"', '"id"', '"plan "']),
    ("duckdb", ['"total"', '"id"', '"plan "']),
])
def test_columns_follow_the_model_order(warehouse, expected):
    assert insert_columns(["id", "plan ", "total"], ["total", "id", "plan "], warehouse) == expected


def test_letter_case_is_the_tables():
    assert insert_columns(["Id", "TOTAL"], ["total", "id"]) == ["`TOTAL`", "`Id`"]


def test_snowflake_columns_that_differ_in_case_stay_apart():
    assert insert_columns(["id", "ID"], ["ID", "id"], "snowflake") == ['"ID"', '"id"']


def test_quote_character_in_a_name_is_escaped():
    assert insert_columns(['a"b'], ['a"b'], "snowflake") == ['"a""b"']


@pytest.mark.parametrize("table, model, message", [
    # Same number of columns: an insert by position ran, and each value from `total` on landed one column off.
    (["id", "plan", "total", "area"], ["id", "plan_qa", "area", "flag"],
     "Returned by the model but not in the table: plan_qa, flag. "
     "In the table but not returned by the model: plan, total."),
    (["id"], ["id", "flag"], "Returned by the model but not in the table: flag. The table was not changed."),
    (["id", "total"], ["id"], "In the table but not returned by the model: total. The table was not changed."),
    # Two model columns cannot share one table column.
    (["id"], ["id", "ID"], "Returned by the model but not in the table: ID."),
])
def test_different_columns_are_refused(table, model, message):
    with pytest.raises(CompilerError) as error:
        insert_columns(table, model)
    assert message in str(error.value)


def test_the_check_runs_before_the_truncate_and_feeds_the_insert():
    check = SOURCE.index("set insert_columns = prophecy_basics.truncate_insert_columns(existing_relation, sql)")
    truncate = SOURCE.index("do prophecy_basics.prophecy_truncate_relation(existing_relation)")
    insert = SOURCE.index("insert into {{ target_relation }} ({{ insert_columns | join(', ') }})")
    assert check < truncate < insert
