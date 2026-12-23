"""DataCleansing with a split input (New input columns on, or "Remove columns that are entirely NULL") reads the input's
columns when the model runs. dc_runtime_schema keeps each column's dbt `Column.data_type` as the warehouse reports it
(used for casts), and dc_kind gives the kind that decides which options apply: text, number, date, time or other.
The data types below are what the dbt adapters return (dbt-duckdb renders every DuckDB text column as
`character varying(256)`, dbt-snowflake every text column as `character varying(<n>)`).
"""
import pytest

from dbt_render import Column, Renderer


def runtime_schema(target, columns):
    r = Renderer(target, execute=True, get_columns=lambda rel: [Column(n, t) for n, t in columns])
    return {c["name"]: c["dataType"] for c in r.ns.dc_runtime_schema("in0")}


def kind(target, dtype):
    return Renderer(target).ns.dc_kind(dtype)


@pytest.mark.parametrize("target", ["databricks", "snowflake", "duckdb", "bigquery"])
def test_runtime_schema_keeps_the_warehouse_type(target):
    columns = [("id", "int"), ("name", "character varying(256)"), ("ntz", "timestamp_ntz"),
               ("tz", "TIMESTAMP_TZ"), ("st", "struct<a:int>")]
    assert runtime_schema(target, columns) == dict(columns)


TIME = [
    # every timestamp variant, as a warehouse reports it or as the gem's schema names it
    "timestamp", "TIMESTAMP", "timestamp_ntz", "timestamp_ltz", "timestamp_tz", "TIMESTAMP_NTZ(9)", "timestamp_ntz(9)",
    "TIMESTAMP WITH TIME ZONE", "timestamp(6) with time zone", "timestamptz", "TIMESTAMP_S", "TIMESTAMP_MS",
    "TIMESTAMP_NS", "DATETIME", "datetime", "Timestamp", "TimestampTZ", "TimestampNs",
]
TEXT = ["string", "String", "STRING", "varchar", "varchar(10)", "VARCHAR(10)", "char(3)", "CHAR(3)", "character(1)",
        "character varying(256)", "character varying(16777216)", "text", "bpchar", "nvarchar(5)"]
NUMBER = ["int", "integer", "Integer", "bigint", "smallint", "tinyint", "long", "decimal(10,2)", "Decimal(6, 1)",
          "NUMBER(38,0)", "number", "numeric(18,3)", "float", "double", "double precision", "real", "Double"]
OTHER = ["time", "TIME", "time with time zone", "timetz", "boolean", "Boolean", "binary", "struct<a:int>",
         "STRUCT(a INTEGER)", "STRUCT<a INT64>", "array<int>", "ARRAY", "INTEGER[]", "map<string,int>",
         "MAP(VARCHAR, INTEGER)", "OBJECT", "VARIANT", "interval", "geography", "", None,
         # DuckDB lists are not their element's kind
         "TIMESTAMP[]", "timestamp_ns[]", "DECIMAL(10,2)[]", "VARCHAR[]", "DATE[]", "INTEGER[3]", "STRUCT(a INTEGER)[]"]


@pytest.mark.parametrize("target", ["databricks", "snowflake", "duckdb", "bigquery"])
def test_kind_of_each_type(target):
    for dtype in TIME:
        assert kind(target, dtype) == "time", dtype
    for dtype in TEXT:
        assert kind(target, dtype) == "text", dtype
    for dtype in NUMBER:
        assert kind(target, dtype) == "number", dtype
    for dtype in OTHER:
        assert kind(target, dtype) == "other", dtype
    assert kind(target, "date") == kind(target, "DATE") == kind(target, "Date") == "date"


@pytest.mark.parametrize("target, dtype", [
    ("snowflake", "BYTEINT"), ("bigquery", "INT64"), ("bigquery", "FLOAT64"), ("bigquery", "BIGNUMERIC"),
    ("duckdb", "HUGEINT"), ("duckdb", "UBIGINT"), ("duckdb", "UTINYINT"), ("duckdb", "INT32"),
])
def test_warehouse_specific_numbers(target, dtype):
    assert kind(target, dtype) == "number"


def test_databricks_varchar_and_char_columns_are_text():
    # what Databricks reports for VARCHAR(20) and CHAR(8) columns (DESCRIBE TABLE: varchar(20), char(8)): the text
    # rules run on them when the columns are read as the model runs (they were skipped before #465)
    columns = [("id", "int"), ("vc", "varchar(20)"), ("ch", "char(8)"), ("st", "string"), ("v2", "VARCHAR(20)"),
               ("amount", "decimal(10,2)"), ("d", "date"), ("ts", "timestamp")]
    assert {n: kind("databricks", t) for n, t in columns} == {
        "id": "number", "vc": "text", "ch": "text", "st": "text", "v2": "text", "amount": "number", "d": "date",
        "ts": "time"}
