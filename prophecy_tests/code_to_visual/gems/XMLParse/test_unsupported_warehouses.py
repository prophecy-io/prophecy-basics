from pathlib import Path

import pytest
from jinja2 import Environment

MACRO_FILE = Path(__file__).resolve().parents[4] / "macros" / "XMLParse.sql"


class CompilerError(Exception):
    pass


class Exceptions:
    @staticmethod
    def raise_compiler_error(message):
        raise CompilerError(message)


def render(macro_name, execute=True):
    source = MACRO_FILE.read_text() + (
        "{{ " + macro_name + "(['src'], 'xml_col', 'parseFromSchema', '', 'a INT') }}"
    )
    return Environment().from_string(source).render(exceptions=Exceptions, execute=execute, log=lambda *a, **k: "")


@pytest.mark.parametrize("macro_name, warehouse", [
    ("duckdb__XMLParse", "DuckDB"),
    ("bigquery__XMLParse", "BigQuery"),
])
def test_unsupported_warehouse_raises(macro_name, warehouse):
    with pytest.raises(CompilerError) as error:
        render(macro_name)
    assert str(error.value) == f"XMLParse is not supported on {warehouse}. It runs on Databricks and Snowflake."


@pytest.mark.parametrize("macro_name", ["duckdb__XMLParse", "bigquery__XMLParse"])
def test_unsupported_warehouse_does_not_break_parsing(macro_name):
    assert render(macro_name, execute=False).strip() == ""

