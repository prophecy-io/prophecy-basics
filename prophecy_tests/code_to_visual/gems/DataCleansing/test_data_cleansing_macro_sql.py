"""The SQL the DataCleansing macro writes, rendered per warehouse without a connection (dbt_render).

- A call in the original positional form (every gem saved before the redesign) writes exactly the SQL it wrote before:
  golden_positional_sql.json holds the calls and their SQL on each warehouse, rendered from macros/DataCleansing.sql at
  commit ca74cbd (before columns had a kind).
- The named form decides by the column's kind: "NULL to custom" on time columns fills every timestamp in the column's
  own type, and a column no option changed is passed through without a cast.
- A gem dropped on the canvas (newGemProperties) writes a call that renders on every warehouse.
"""
import dataclasses
import importlib.util
import json
import os
import sys

import pytest

from dbt_render import Column, Renderer

HERE = os.path.dirname(os.path.abspath(__file__))
TARGETS = ["databricks", "snowflake", "duckdb", "bigquery"]


def golden():
    return json.load(open(os.path.join(HERE, "golden_positional_sql.json")))


def flat(sql):
    # one line; DuckDB's quote_identifier writes a space before the name
    return " ".join(sql.split()).replace("( \"", "(\"").replace(", \"", ", \"")


@pytest.mark.parametrize("target", TARGETS)
def test_positional_calls_write_the_same_sql(target):
    g = golden()
    r = Renderer(target)
    for case, call in g["calls"].items():
        assert r.render(call) == g["sql"][target][case], case


# ------------------------------------------------------------------------------------------ the named form

COLUMNS = {
    "databricks": [("id", "int"), ("s", "string"), ("ts", "timestamp"), ("ntz", "timestamp_ntz"),
                   ("st", "struct<a:int>"), ("arr", "array<int>"), ("m", "map<string,int>")],
    "snowflake": [("ID", "NUMBER(38,0)"), ("S", "character varying(16777216)"), ("NTZ", "TIMESTAMP_NTZ"),
                  ("LTZ", "TIMESTAMP_LTZ"), ("TZ", "TIMESTAMP_TZ"), ("OBJ", "OBJECT"), ("ARR", "ARRAY")],
    "duckdb": [("id", "INTEGER"), ("s", "character varying(256)"), ("ts", "TIMESTAMP"),
               ("tz", "TIMESTAMP WITH TIME ZONE"), ("ns", "TIMESTAMP_NS"), ("st", "STRUCT(a INTEGER)"),
               ("arr", "INTEGER[]")],
    "bigquery": [("id", "INT64"), ("s", "STRING"), ("ts", "TIMESTAMP"), ("dt", "DATETIME"), ("st", "STRUCT<a INT64>"),
                 ("arr", "ARRAY<INT64>")],
}
TIME_COLUMNS = {"databricks": ["ts", "ntz"], "snowflake": ["NTZ", "LTZ", "TZ"], "duckdb": ["ts", "tz", "ns"],
                "bigquery": ["ts", "dt"]}
UNTOUCHED = {"databricks": ["st", "arr", "m"], "snowflake": ["OBJ", "ARR"], "duckdb": ["st", "arr"],
             "bigquery": ["st", "arr"]}


def static_schema(target):
    """The gem's schema argument: Prophecy's names, every timestamp variant reads Timestamp (BigQuery: Datetime too)."""
    def name(t):
        t = t.lower()
        if t.startswith("timestamp"):
            return "Timestamp"
        return {"datetime": "Datetime", "int": "Integer", "integer": "Integer", "int64": "Integer",
                "string": "String", "date": "Date"}.get(t.split("(")[0], t.split("(")[0].split("<")[0].title())
    return json.dumps([{"name": n, "dataType": name(t)} for n, t in COLUMNS[target]])


def named_call(target, **extra):
    names = [n for n, _ in COLUMNS[target]]
    args = dict(relation_name="['in0']", schema=repr(static_schema(target)), modifyCase="'keepOriginal'",
                columnNames=str(names), replaceNullTimeWith="'1970-01-01 00:00:00.0'", escapeTextValue="true",
                textEmptyMode="'leave'", numberEmptyMode="'leave'", dateEmptyMode="'leave'",
                timeEmptyMode="'nullToCustom'")
    args.update(extra)
    return "{{ prophecy_basics.DataCleansing(" + ", ".join(f"{k}={v}" for k, v in args.items()) + ") }}"


class _Counts:
    """run_query for "Remove columns that are entirely NULL": two rows, every column holds a value."""
    def __init__(self, sql):
        self.rows = [[2] * (sql.count("COUNT(") + 1)]


def render(target, call, runtime):
    r = Renderer(target, execute=runtime, get_columns=lambda rel: [Column(n, t) for n, t in COLUMNS[target]],
                 run_query=_Counts)
    return flat(r.render(call))


def select_list(sql):
    return sql[sql.rindex("SELECT ") + len("SELECT "):sql.rindex(" FROM cleansed_data")]


def column_expr(target, sql, name):
    quote = '"' if target in ("snowflake", "duckdb") else "`"
    parts, depth, start, text = [], 0, 0, select_list(sql)
    if text.strip() == "*":  # Snowflake selects * when no column changed
        return f"{quote}{name}{quote}"
    for i, ch in enumerate(text):  # the select list's top-level commas
        depth += {"(": 1, ")": -1, "<": 1, ">": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
    parts.append(text[start:].strip())
    for part in parts:
        if part.endswith(f"AS {quote}{name}{quote}") or part.strip() == f"{quote}{name}{quote}":
            return part
    raise AssertionError(f"{name} not in {sql}")


RUNTIME_CASES = {
    "listed: remove all-NULL columns on, new input columns off": dict(removeColumnNullAllRows="true",
                                                                       input_relations="['in0']"),
    "new input columns on": dict(columnNames="[]", excludedColumns="[]", input_relations="['in0']"),
}


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("case", sorted(RUNTIME_CASES))
def test_types_read_when_the_model_runs_fill_every_timestamp_in_its_own_type(target, case):
    sql = render(target, named_call(target, **RUNTIME_CASES[case]), runtime=True)
    types = dict(COLUMNS[target])
    for name in TIME_COLUMNS[target]:
        expr = column_expr(target, sql, name)
        assert f"CAST('1970-01-01 00:00:00.0' AS {types[name].lower()})" in expr, expr
        assert "::" not in expr and not expr.startswith("CAST("), expr


@pytest.mark.parametrize("target", TARGETS)
def test_static_schema_fills_every_timestamp_without_naming_a_type(target):
    sql = render(target, named_call(target), runtime=False)
    for name in TIME_COLUMNS[target]:
        expr = column_expr(target, sql, name)
        assert expr.startswith("COALESCE("), expr
        assert "::" not in expr and "AS timestamp)" not in expr.lower().replace("as timestamp_ntz)", ""), expr
    if target == "databricks":
        # Databricks would make COALESCE(timestamp, string) a string: TIMESTAMP_NTZ widens to the column's type
        assert "CAST('1970-01-01 00:00:00.0' AS TIMESTAMP_NTZ)" in column_expr(target, sql, "ntz")


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("runtime", [False, True])
def test_columns_no_option_changed_are_not_cast(target, runtime):
    extra = RUNTIME_CASES["new input columns on"] if runtime else {}
    sql = render(target, named_call(target, timeEmptyMode="'leave'", **extra), runtime=runtime)
    quote = '"' if target in ("snowflake", "duckdb") else "`"
    for name, _ in COLUMNS[target]:
        assert column_expr(target, sql, name) == f"{quote}{name}{quote}", sql


def test_snowflake_offset_kept():
    # TIMESTAMP_TZ / _LTZ were cast to TIMESTAMP (NTZ) before, which dropped the offset
    sql = render("snowflake", named_call("snowflake", textEmptyMode="'nullToBlank'", **RUNTIME_CASES["new input columns on"]),
                 runtime=True)
    assert column_expr("snowflake", sql, "TZ") == \
        "COALESCE(\"TZ\", CAST('1970-01-01 00:00:00.0' AS timestamp_tz)) AS \"TZ\""
    assert "::timestamp" not in sql
    assert column_expr("snowflake", sql, "S") == \
        "COALESCE(\"S\", '')::character varying(16777216) AS \"S\""


def test_time_alone_is_not_a_timestamp():
    call = ("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema='[{\"name\": \"t\", \"dataType\": \"time\"}]', "
            "modifyCase='keepOriginal', columnNames=['t'], escapeTextValue=true, timeEmptyMode='nullToCustom') }}")
    assert column_expr("duckdb", render("duckdb", call, runtime=False), "t") == '"t"'


# BigQuery refuses a parameterized type in a CAST ("Parameterized types are not allowed in CAST expressions"): the gem's
# schema can carry one (BigNumeric(38, 18) from a Postgres source, Decimal(38, 18), String(10)), in either call form.
BQ_SCHEMA = ('[{"name": "amount", "dataType": "BigNumeric(38, 18)"}, {"name": "n", "dataType": "Numeric(38, 9)"}, '
             '{"name": "d", "dataType": "Decimal(38, 18)"}, {"name": "big", "dataType": "Decimal(76, 38)"}, '
             '{"name": "s", "dataType": "String(10)"}, {"name": "dec", "dataType": "numeric"}]')
BQ_CASTS = {"amount": "BIGNUMERIC", "n": "NUMERIC", "d": "BIGNUMERIC", "big": "BIGNUMERIC", "s": "STRING",
            "dec": "numeric"}


@pytest.mark.parametrize("form", ["positional", "named"])
def test_bigquery_casts_without_type_parameters(form):
    names = str(list(BQ_CASTS))
    if form == "positional":
        call = ("{{ prophecy_basics.DataCleansing(['in0'], " + BQ_SCHEMA + ", 'keepOriginal', " + names +
                ", false, 'NA', true, 0, true) }}")
    else:
        call = ("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=" + repr(BQ_SCHEMA) +
                ", modifyCase='keepOriginal', columnNames=" + names + ", trimWhiteSpace=true, escapeTextValue=true, "
                "numberEmptyMode='nullToZero') }}")
    sql = flat(Renderer("bigquery").render(call))
    for name, cast in BQ_CASTS.items():
        expr = column_expr("bigquery", sql, name)
        inner = f"TRIM(`{name}`)" if name == "s" else f"COALESCE(`{name}`, 0)"
        assert expr == f"CAST({inner} AS {cast}) AS `{name}`", sql


# ------------------------------------------------------------------------------------------ a new gem

pytest.importorskip("prophecy")
GEM_FILE = os.path.join(HERE, "..", "..", "..", "..", "gems", "DataCleansing.py")


@pytest.fixture(scope="module")
def mod():
    spec = importlib.util.spec_from_file_location("data_cleansing_gem_for_sql", GEM_FILE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("runtime", [False, True])
def test_a_new_gem_renders_on_every_warehouse(mod, target, runtime):
    """The call a gem dropped on the canvas writes (newGemProperties: every column, new input columns too; text NULL
    to blank and trimmed; numbers NULL to 0; dates and times left as they are), with its split input."""
    props = dataclasses.replace(mod.DataCleansing.DataCleansingProperties(), relation_name=["in0"],
                                schema=static_schema(target), _inputRelations=["'in0'"],
                                **mod.DC_NEW_GEM_PROPERTIES)
    code = mod.DataCleansing().apply(props)
    assert "excludedColumns=[]" in code and "input_relations=['in0']" in code
    sql = render(target, code, runtime=runtime)
    quote = '"' if target in ("snowflake", "duckdb") else "`"
    text = column_expr(target, sql, COLUMNS[target][1][0])
    assert "COALESCE(" in text and "''" in text and "TRIM(" in text, text
    number = column_expr(target, sql, COLUMNS[target][0][0])
    assert f"COALESCE({quote}{COLUMNS[target][0][0]}{quote}, 0)" in number, number
    for name in TIME_COLUMNS[target] + UNTOUCHED[target]:
        assert column_expr(target, sql, name) == f"{quote}{name}{quote}", sql


def test_databricks_varchar_and_char_are_cleaned_as_text():
    # read as the model runs: varchar(n) / char(n) are text, and cast to string (CHAR(n) would pad the trim back)
    call = ("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema='[]', modifyCase='keepOriginal', "
            "columnNames=[], trimWhiteSpace=true, escapeTextValue=true, textEmptyMode='nullToBlank', "
            "excludedColumns=[], input_relations=['in0']) }}")
    r = Renderer("databricks", execute=True,
                 get_columns=lambda rel: [Column("vc", "varchar(20)"), Column("ch", "char(8)")])
    sql = flat(r.render(call))
    assert column_expr("databricks", sql, "vc") == "CAST(LTRIM(RTRIM(COALESCE(`vc`, ''))) AS string) AS `vc`"
    assert column_expr("databricks", sql, "ch") == "CAST(LTRIM(RTRIM(COALESCE(`ch`, ''))) AS string) AS `ch`"


@pytest.mark.parametrize("runtime", [False, True])
def test_duckdb_lists_of_timestamps_and_decimals_are_passed_through(runtime):
    # "NULL to custom" on time columns and "NULL to 0" must not COALESCE a list with a single value
    call = ("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema='[{\"name\": \"tss\", \"dataType\": "
            "\"TIMESTAMP[]\"}, {\"name\": \"decs\", \"dataType\": \"DECIMAL(10,2)[]\"}]', modifyCase='keepOriginal', "
            "columnNames=['tss', 'decs'], escapeTextValue=true, numberEmptyMode='nullToZero', timeEmptyMode='nullToCustom', "
            "removeColumnNullAllRows=true, input_relations=['in0']) }}")
    r = Renderer("duckdb", execute=runtime, run_query=_Counts,
                 get_columns=lambda rel: [Column("tss", "TIMESTAMP[]"), Column("decs", "DECIMAL(10,2)[]")])
    sql = flat(r.render(call))
    assert column_expr("duckdb", sql, "tss") == '"tss"' and column_expr("duckdb", sql, "decs") == '"decs"', sql


# ------------------------------------------- "Remove rows / columns that are entirely NULL", before and after cleaning

def remove_null_sql(target, text, number, rows=True, columns=True):
    """The model's SQL and the COUNT query, for a gem with both columns cleaned."""
    text_type, number_type = {"databricks": ("string", "int"), "snowflake": ("TEXT", "NUMBER(38,0)"),
                              "duckdb": ("VARCHAR", "INTEGER"), "bigquery": ("STRING", "INT64")}[target]
    queries = []

    def run_query(sql):
        queries.append(flat(sql))
        return _Counts(sql)

    r = Renderer(target, execute=True, run_query=run_query,
                 get_columns=lambda rel: [Column("name", text_type), Column("amount", number_type)])
    sql = r.render("{{ prophecy_basics.DataCleansing(relation_name=['in0'], schema=[], modifyCase='keepOriginal', "
                   f"columnNames=[], excludedColumns=[], textEmptyMode='{text}', numberEmptyMode='{number}', "
                   f"trimWhiteSpace=true, escapeTextValue=true, removeRowNullAllCols={str(rows).lower()}, "
                   f"removeColumnNullAllRows={str(columns).lower()}, input_relations=['in0']) }}}}")
    return flat(sql), queries


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("text,number", [("blankToNull", "leave"), ("leave", "zeroToNull"),
                                         ("blankToNull", "nullToZero")])
def test_an_option_that_makes_nulls_checks_the_cleaned_values_too(target, text, number):
    sql, queries = remove_null_sql(target, text, number)
    assert sql.startswith("WITH cleansed_rows AS (") and sql.count("IS NOT NULL OR") == 2, sql
    assert len(queries) == 1  # the input and the cleaned values are counted in one scan
    # the counted expression is the one the model selects, without its alias
    cleaned = [part.split(") AS dc_c")[0] for part in queries[0].split("COUNT(") if ") AS dc_c" in part]
    assert cleaned and all(expr in sql for expr in cleaned), queries


@pytest.mark.parametrize("target", TARGETS)
@pytest.mark.parametrize("text,number", [("leave", "leave"), ("nullToBlank", "nullToZero"),
                                         ("nullToCustom", "nullToCustom")])
def test_without_such_an_option_only_the_input_is_checked(target, text, number):
    sql, queries = remove_null_sql(target, text, number)
    assert sql.startswith("WITH cleansed_data AS (") and sql.count("IS NOT NULL OR") == 1, sql
    assert len(queries) == 1 and queries[0].count("COUNT(") == 3, queries


@pytest.mark.parametrize("target", TARGETS)
def test_each_remove_switch_adds_only_its_own_check(target):
    sql, queries = remove_null_sql(target, "blankToNull", "leave", rows=False)
    assert "cleansed_rows" not in sql and " AS dc_c" in queries[0]
    sql, queries = remove_null_sql(target, "blankToNull", "leave", columns=False)
    assert "cleansed_rows" in sql and queries == []
