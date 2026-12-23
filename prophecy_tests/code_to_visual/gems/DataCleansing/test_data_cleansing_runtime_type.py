"""DataCleansing with a split input (New input columns on, or "Remove columns that are entirely NULL") reads the input's
columns when the model runs: dc_runtime_schema maps each column's dbt `Column.data_type` to the type names the
cleaning rules check ("string" for the text rules). dbt-duckdb renders every DuckDB text column as
`character varying(256)` (checked with dbt-duckdb 1.10), so that form has to map to "string" or no text rule runs.
"""
import os
import types

import jinja2
import pytest

MACROS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..", "macros")
PREFIX = {"databricks": "default", "bigquery": "bigquery", "snowflake": "snowflake", "duckdb": "duckdb"}


class _Return(Exception):
    def __init__(self, value):
        super().__init__("return")
        self.value = value


def runtime_schema(dialect, columns):
    """dc_runtime_schema over a relation whose columns are ``[(name, data_type)]``."""
    env = jinja2.Environment(extensions=["jinja2.ext.do", "jinja2.ext.loopcontrols"], undefined=jinja2.StrictUndefined)
    holder = {}

    def call(name):
        macro = getattr(holder["module"], name)

        def wrapped(*a, **k):
            try:
                return str(macro(*a, **k))
            except _Return as r:
                return r.value
        return wrapped

    class Namespace:
        def __getattr__(self, name):
            return call(name)

    def dispatch(name, package=None):
        for candidate in (f"{PREFIX[dialect]}__{name}", f"default__{name}"):
            if hasattr(holder["module"], candidate):
                return call(candidate)
        raise AssertionError(name)

    def do_return(value):
        raise _Return(value)

    def get_columns(relation):
        return [types.SimpleNamespace(name=n, data_type=t) for n, t in columns]

    ctx = {
        "prophecy_basics": Namespace(),
        "adapter": types.SimpleNamespace(dispatch=dispatch, get_columns_in_relation=get_columns),
        "return": do_return,
        "log": lambda *a, **k: "",
        "execute": True,
    }
    source = open(os.path.join(MACROS, "DataCleansing.sql")).read()
    holder["module"] = env.from_string(source).make_module(vars=ctx)
    return {c["name"]: c["dataType"] for c in call("dc_runtime_schema")("in0")}


def test_duckdb_text_columns_are_string():
    # what dbt-duckdb 1.10 returns for VARCHAR, VARCHAR(10), TEXT and CHAR(3) columns, and the other types unchanged
    got = runtime_schema("duckdb", [("id", "INTEGER"), ("name", "character varying(256)"), ("t", "VARCHAR"),
                                    ("c", "char(3)"), ("b", "bpchar"), ("amount", "DECIMAL(10,2)"),
                                    ("d", "DATE"), ("ts", "TIMESTAMP"), ("tz", "TIMESTAMP WITH TIME ZONE")])
    assert got == {"id": "integer", "name": "string", "t": "string", "c": "string", "b": "string",
                   "amount": "decimal(10,2)", "d": "date", "ts": "timestamp", "tz": "timestamp with time zone"}


@pytest.mark.parametrize("dialect, data_type", [
    ("snowflake", "character varying(16777216)"), ("snowflake", "VARCHAR"),
    ("databricks", "string"), ("bigquery", "STRING"),
])
def test_other_warehouses_text_columns_are_string(dialect, data_type):
    assert runtime_schema(dialect, [("name", data_type)]) == {"name": "string"}


def test_databricks_varchar_and_char_columns_are_string():
    # what Databricks reports for VARCHAR(20) and CHAR(8) columns (DESCRIBE TABLE: varchar(20), char(8)); the gem's
    # static schema lists them as String, so the text rules must run on them when New input columns is on
    got = runtime_schema("databricks", [("id", "int"), ("vc", "varchar(20)"), ("ch", "char(8)"), ("st", "string"),
                                        ("v2", "VARCHAR(20)"), ("amount", "decimal(10,2)"), ("d", "date"),
                                        ("ts", "timestamp")])
    assert got == {"id": "integer", "vc": "string", "ch": "string", "st": "string", "v2": "string",
                   "amount": "decimal(10,2)", "d": "date", "ts": "timestamp"}
