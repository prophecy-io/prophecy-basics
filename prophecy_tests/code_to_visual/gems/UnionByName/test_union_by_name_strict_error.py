import json
import pathlib

import jinja2
import pytest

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


@pytest.mark.parametrize("variant", ["default", "snowflake", "duckdb"])
def test_strict_mismatch_names_both_relations_and_original_columns(variant):
    with pytest.raises(CompilerError) as err:
        render(variant, ["orders_2024", "orders_2025"],
               [schema("id", "Amount"), schema("id", "Region")],
               "nameBasedUnionOperation")
    message = str(err.value)
    assert "'orders_2025'" in message
    assert "'orders_2024'" in message
    assert "Extra: Region" in message
    assert "Missing: Amount" in message
    assert "Allow Missing Columns" in message
