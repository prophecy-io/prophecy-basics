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


def run_macro(name, *args, table=(), model=(), warehouse="databricks"):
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
    macros = SOURCE[SOURCE.index("{% macro truncate_insert_by("):SOURCE.index("{% macro prophecy_truncate_relation(")]
    env = jinja2.Environment(extensions=["jinja2.ext.do"], undefined=jinja2.StrictUndefined)
    getattr(env.from_string(macros).make_module(context), name)(*args)
    return returned[0]


def insert_columns(table, model, warehouse="databricks", by="name"):
    return run_macro("truncate_insert_columns", "db.t", "select 1", by, table=table, model=model, warehouse=warehouse)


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


def test_by_position_the_names_may_differ():
    assert insert_columns(["CUST_ID", "area"], ["customer_id", "CUST_ID"], by="position") == ["`CUST_ID`", "`area`"]


@pytest.mark.parametrize("model", [["id"], ["id", "area", "flag"]])
def test_by_position_the_number_of_columns_must_match(model):
    with pytest.raises(CompilerError) as error:
        insert_columns(["id", "area"], model, by="position")
    assert f"the model returns {len(model)} columns and the table has 2. The table was not changed." in str(error.value)


def test_the_message_offers_position_only_where_it_can_work():
    for model, offered in [(["customer_id"], True), (["customer_id", "flag"], False)]:
        with pytest.raises(CompilerError) as error:
            insert_columns(["CUST_ID"], model)
        assert ("set truncate_insert_by='position'" in str(error.value)) is offered


@pytest.mark.parametrize("value, insert_by", [("name", "name"), ("position", "position"), (" Position ", "position")])
def test_the_config_values(value, insert_by):
    assert run_macro("truncate_insert_by", value) == insert_by


@pytest.mark.parametrize("value", ["order", "", None])
def test_another_config_value_is_refused(value):
    with pytest.raises(CompilerError) as error:
        run_macro("truncate_insert_by", value)
    assert f"truncate_insert_by is '{value}'. Use 'name' (the default) or 'position'." in str(error.value)


def test_the_check_runs_before_the_truncate_and_feeds_the_insert():
    assert "prophecy_basics.truncate_insert_by(config.get('truncate_insert_by', 'name'))" in SOURCE
    check = SOURCE.index("set insert_columns = prophecy_basics.truncate_insert_columns(existing_relation, sql, insert_by)")
    truncate = SOURCE.index("do prophecy_basics.prophecy_truncate_relation(existing_relation)")
    insert = SOURCE.index("insert into {{ target_relation }} ({{ insert_columns | join(', ') }})")
    assert check < truncate < insert
