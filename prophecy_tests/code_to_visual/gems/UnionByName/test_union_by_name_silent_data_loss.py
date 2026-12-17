import json
import pathlib

import jinja2
import pytest

MACRO_FILE = pathlib.Path(__file__).resolve().parents[4] / "macros" / "UnionByName.sql"
VARIANTS = ["default", "snowflake", "duckdb"]


class CompilerError(Exception):
    pass


class _Exceptions:
    @staticmethod
    def raise_compiler_error(message):
        raise CompilerError(message)


def render(variant, relations, schemas, mode="allowMissingColumns"):
    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.globals.update(fromjson=json.loads, exceptions=_Exceptions)
    macros = env.from_string(MACRO_FILE.read_text()).module
    return str(getattr(macros, f"{variant}__UnionByName")(relations, schemas, mode))


def schema(*names):
    return json.dumps([{"name": n, "dataType": "integer"} for n in names])


@pytest.mark.parametrize("variant", VARIANTS)
def test_one_input_with_columns_differing_only_by_case_is_rejected(variant):
    with pytest.raises(CompilerError) as err:
        render(variant, ["A", "B"], [schema("id", "ID"), schema("Id")])
    message = str(err.value)
    assert "'A'" in message
    assert "'id'" in message and "'ID'" in message


@pytest.mark.parametrize("variant", VARIANTS)
def test_more_tables_than_column_lists_is_rejected(variant):
    with pytest.raises(CompilerError, match="3 input tables but 2 column lists"):
        render(variant, ["A", "B", "C"], [schema("id"), schema("id")])


@pytest.mark.parametrize("variant", VARIANTS)
def test_more_column_lists_than_tables_is_rejected(variant):
    with pytest.raises(CompilerError, match="2 input tables but 3 column lists"):
        render(variant, ["A", "B"], [schema("id"), schema("id"), schema("id")])


def without_quotes(sql):
    return sql.replace("`", "").replace('"', "")


@pytest.mark.parametrize("variant", VARIANTS)
def test_same_column_with_different_case_across_inputs_still_aligns(variant):
    sql = without_quotes(render(variant, ["A", "B"], [schema("id"), schema("ID")]))
    assert "select id as id from A" in sql
    assert "select ID as id from B" in sql


@pytest.mark.parametrize("variant", VARIANTS)
def test_comma_separated_relation_names_still_render(variant):
    sql = without_quotes(render(variant, "A, B", [schema("id"), schema("id")]))
    assert "from A" in sql and "from B" in sql


@pytest.mark.parametrize("variant", VARIANTS)
def test_equal_counts_and_distinct_names_render_unchanged(variant):
    sql = render(variant, ["A", "B"], [schema("id", "x"), schema("id", "y")])
    assert sql.count("union all") == 1
    assert sql.count("null as") == 2
