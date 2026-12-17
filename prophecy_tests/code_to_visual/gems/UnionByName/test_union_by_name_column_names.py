import json
import pathlib

import jinja2

MACRO_FILE = pathlib.Path(__file__).resolve().parents[4] / "macros" / "UnionByName.sql"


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


def test_duckdb_quotes_names_with_spaces_and_keywords():
    sql = render(
        "duckdb",
        ["a", "b"],
        [schema("first name", "order"), schema("first name")],
    )
    assert '"first name" as "first name"' in sql
    assert '"order" as "order"' in sql
    assert 'null as "order"' in sql


def test_default_doubles_backtick_inside_name():
    sql = render("default", ["a", "b"], [schema("x`y"), schema("x`y")])
    assert "`x``y` as `x``y`" in sql


def test_snowflake_doubles_double_quote_inside_name():
    sql = render("snowflake", ["a", "b"], [schema('a"b'), schema('a"b')])
    assert '"a""b" as "a""b"' in sql


def test_duckdb_doubles_double_quote_inside_name():
    sql = render("duckdb", ["a", "b"], [schema('a"b'), schema("c")])
    assert '"a""b" as "a""b"' in sql
    assert 'null as "a""b"' in sql


def test_default_ordinary_mixed_case_name_is_unchanged():
    sql = render("default", ["a", "b"], [schema("id"), schema("ID")])
    assert "`id` as `id`" in sql
    assert "`ID` as `id`" in sql


def test_duckdb_mixed_case_names_keep_the_first_inputs_spelling():
    sql = render("duckdb", ["a", "b"], [schema("id"), schema("ID")])
    assert '"id" as "id"' in sql
    assert '"ID" as "id"' in sql
