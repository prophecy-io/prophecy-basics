"""macros/Union.sql rendered as dbt would (union_render.py): the SQL per warehouse and mode, run on DuckDB, the
columns read at run time from the planner's relations, and the errors."""
import json
import os
import sys

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from union_render import CompilerError, render, render_code  # noqa: E402

A = ["id", "Name", "amt"]
B = ["NAME", "id", "extra"]
B_SAME_CASE = ["Name", "id", "extra"]  # B with A's spelling of Name: Snowflake's BY NAME lines it up


def schema(cols):
    return json.dumps([{"name": c, "dataType": "x"} for c in cols])


def args(match="name", keep="all", on="warn", mapping=None, stack=None, preserve=True, source="", dynamic=False,
         relations=("a", "b"), labels=("A", "B's"), cols=(A, B), input_relations=None):
    n = len(relations)
    return [list(relations), list(labels), [schema(c) for c in cols], [f"in{i}" for i in range(n)], match, keep, on,
            mapping or [], stack or [], preserve, source, dynamic]


def kwargs(input_relations=None, **_):
    """The planner's relations, passed as the keyword input_relations (as apply() writes it), or left out."""
    return {"input_relations": input_relations} if input_relations is not None else {}


# ---------------------------------------------------------------------------------------------- SQL per warehouse

@pytest.mark.parametrize("dialect,kw,sql", [
    ("snowflake", {"cols": (A, B_SAME_CASE)}, "SELECT * FROM a\nUNION ALL BY NAME SELECT * FROM b"),
    ("duckdb", {"preserve": False}, "SELECT * FROM a\nUNION BY NAME SELECT * FROM b"),
    ("bigquery", {}, "SELECT * FROM a\nFULL UNION ALL BY NAME SELECT * FROM b"),
    ("bigquery", {"preserve": False, "on": "error"}, "SELECT * FROM a\nUNION DISTINCT BY NAME SELECT * FROM b"),
    ("bigquery", {"keep": "common"}, "SELECT * FROM a\nINNER UNION ALL BY NAME SELECT * FROM b"),
    ("databricks", {},
     "SELECT `id` AS `id`, `Name` AS `Name`, `amt` AS `amt`, NULL AS `extra` FROM a\n"
     "UNION ALL SELECT `id` AS `id`, `NAME` AS `Name`, NULL AS `amt`, `extra` AS `extra` FROM b"),
    ("snowflake", {"keep": "common"},
     'SELECT "id" AS "id", "Name" AS "Name" FROM a\nUNION ALL SELECT "id" AS "id", "NAME" AS "Name" FROM b'),
    ("databricks", {"match": "position", "on": "error", "preserve": False},
     "SELECT * FROM a\nUNION SELECT * FROM b"),
    ("bigquery", {"match": "position", "on": "error", "preserve": False},
     "SELECT * FROM a\nUNION DISTINCT SELECT * FROM b"),
    ("duckdb", {"match": "position", "keep": "common", "on": "ignore", "cols": (A, ["x", "y"])},
     'SELECT "id" AS "id", "Name" AS "Name" FROM a\nUNION ALL SELECT "x" AS "id", "y" AS "Name" FROM b'),
    ("duckdb", {"match": "position", "on": "ignore", "cols": (["x"], A)},
     'SELECT "x" AS "x", NULL AS "Name", NULL AS "amt" FROM a\nUNION ALL SELECT "id" AS "x", "Name" AS "Name", "amt" AS "amt" FROM b'),
    ("snowflake", {"source": "src", "cols": (A, B_SAME_CASE)},
     "SELECT *, 'A' AS \"src\" FROM a\nUNION ALL BY NAME SELECT *, 'B''s' AS \"src\" FROM b"),
    ("bigquery", {"source": "src"},
     "SELECT *, 'A' AS `src` FROM a\nFULL UNION ALL BY NAME SELECT *, 'B\\'s' AS `src` FROM b"),
    ("databricks", {"match": "manual", "mapping": [{"output": "k", "sources": {"in0": "id", "in1": ""}}],
                    "stack": ["in1"], "source": "src"},
     "SELECT NULL AS `k`, 'B\\'s' AS `src` FROM b\nUNION ALL SELECT `id` AS `k`, 'A' AS `src` FROM a"),
])
def test_sql(dialect, kw, sql):
    assert render(dialect, args(**kw)) == sql


@pytest.mark.parametrize("dialect,sql", [
    ("databricks", "SELECT `x``y` AS `x``y` FROM a\nUNION ALL SELECT `x``y` AS `x``y` FROM b"),
    ("bigquery", "SELECT `x\\`y` AS `x\\`y` FROM a\nUNION ALL SELECT `x\\`y` AS `x\\`y` FROM b"),
    ("snowflake", 'SELECT "x`y" AS "x`y" FROM a\nUNION ALL SELECT "x`y" AS "x`y" FROM b'),
])
def test_quote_characters_in_column_names_are_escaped(dialect, sql):
    assert render(dialect, args(match="position", on="ignore", cols=(["x`y"], ["x`y"]))) == sql
    quoted = render("duckdb", args(match="position", on="ignore", cols=(['a"b'], ['a"b'])))
    assert quoted == 'SELECT "a""b" AS "a""b" FROM a\nUNION ALL SELECT "a""b" AS "a""b" FROM b'


@pytest.mark.parametrize("dialect", ["databricks", "snowflake", "duckdb"])
def test_by_name_stop_the_run(dialect):
    with pytest.raises(CompilerError, match=r"Union: input 'A' is missing extra; input 'B's' is missing amt"):
        render(dialect, args(on="error"))
    same = render(dialect, args(on="error", cols=(A, ["AMT", "name", "ID"])))
    expected = {"databricks": "`AMT` AS `amt`", "snowflake": '"AMT" AS "amt"', "duckdb": "BY NAME"}[dialect]
    assert expected in same


# Snowflake's UNION BY NAME keeps ID and "id" apart (two columns, each half NULL), so when the inputs spell a column
# differently in case the macro writes the projections, which match names case-insensitively like the gem.
CASE_A = ["ID", "NAME", "QTY"]
CASE_B = ["qty", "name", "id"]
CASE_SQL = ('SELECT "ID" AS "ID", "NAME" AS "NAME", "QTY" AS "QTY" FROM a\n'
            'UNION ALL SELECT "id" AS "ID", "name" AS "NAME", "qty" AS "QTY" FROM b')


@pytest.mark.parametrize("on", ["warn", "ignore", "error"])
def test_snowflake_names_differing_in_case_line_up(on):
    logs = []
    assert render("snowflake", args(on=on, cols=(CASE_A, CASE_B)), logs=logs) == CASE_SQL
    assert logs == []


def test_snowflake_names_differing_in_case_stop_the_run_on_a_real_mismatch():
    with pytest.raises(CompilerError, match=r"Union: input 'A' is missing extra"):
        render("snowflake", args(on="error", cols=(CASE_A, CASE_B + ["extra"])))


def test_snowflake_names_differing_in_case_read_at_run_time():
    kw = {"dynamic": True, "input_relations": ["m__a", "m__b"], "on": "ignore", "cols": ([], [])}
    columns_of = {"m__a": CASE_A, "m__b": CASE_B}
    assert render("snowflake", args(**kw), columns_of=lambda r: columns_of[r], kwargs=kwargs(**kw)) == CASE_SQL


def test_snowflake_keeps_by_name_when_case_cannot_be_settled():
    # same spelling everywhere, columns unknown, or one input holding both ID and id: the warehouse's BY NAME
    for cols in ((CASE_A, ["QTY", "NAME", "ID"]), ([], []), (["ID", "id"], ["id"])):
        assert render("snowflake", args(on="ignore", cols=cols)) == "SELECT * FROM a\nUNION ALL BY NAME SELECT * FROM b"


def test_warn_logs_the_missing_columns():
    logs = []
    render("snowflake", args(), logs=logs)
    assert logs == ["Union: the inputs have different columns: input 'A' is missing extra; input 'B's' is missing amt"]
    logs = []
    render("snowflake", args(on="ignore"), logs=logs)
    assert logs == []


def test_unknown_columns():
    with pytest.raises(CompilerError, match="columns of input 'B's' are unknown"):
        render("databricks", args(cols=(A, [])))
    # dbt parse (before execute): any valid query
    assert render("databricks", args(cols=(A, [])), execute=False) == "SELECT * FROM a\nUNION ALL SELECT * FROM b"
    # native forms need no column list
    assert "BY NAME" in render("snowflake", args(cols=([], []), on="ignore"))


def test_columns_read_at_run_time_from_the_planner_relations():
    """dynamicColumns + a planner relation + execute: adapter.get_columns_in_relation, not the schemas argument."""
    asked = []

    def columns_of(relation):
        asked.append(relation)
        return {"m__a": ["id", "new_col"], "m__b": ["ID"]}[relation]

    kw = {"dynamic": True, "input_relations": ["m__a", "m__b"]}
    sql = render("databricks", args(**kw), columns_of=columns_of, kwargs=kwargs(**kw))
    assert asked == ["m__a", "m__b"]
    assert sql == "SELECT `id` AS `id`, `new_col` AS `new_col` FROM a\nUNION ALL SELECT `ID` AS `id`, NULL AS `new_col` FROM b"
    # off, no relation, or before execute: the schemas argument
    for kw, execute in (({"dynamic": False, "input_relations": ["m__a", "m__b"]}, True),
                        ({"dynamic": True}, True),
                        ({"dynamic": True, "input_relations": ["m__a", "m__b"]}, False)):
        asked.clear()
        assert "`amt`" in render("databricks", args(**kw), columns_of=columns_of, execute=execute,
                                 kwargs=kwargs(**kw))
        assert asked == []


def test_apply_writes_planner_relations_dbt_renders():
    """The call as apply() writes it: the planner's relations as the last argument, the keyword input_relations;
    left out (or none per port) when nothing is split, and then the schemas argument gives the columns."""
    head = ("{{ prophecy_basics.Union(['a', 'b'], ['A', 'B'], %s, ['in0', 'in1'], 'name', 'all', 'ignore', [], [], "
            "true, '', true" % [schema(A), schema(B)])
    columns_of = {"m__a": ["x"], "m__b": ["x", "y"]}
    sql = render_code("databricks", head + ", input_relations=[ref('m__a'), ref('m__b')]) }}",
                      columns_of=lambda r: columns_of[r], extra={"ref": lambda name: name})
    assert sql == "SELECT `x` AS `x`, NULL AS `y` FROM a\nUNION ALL SELECT `x` AS `x`, `y` AS `y` FROM b"
    from_schemas = render("databricks", args(match="name", on="ignore", dynamic=True, labels=("A", "B")))
    for tail in (") }}", ", input_relations=[none, none]) }}", ", input_relations=none) }}"):
        assert render_code("databricks", head + tail) == from_schemas


# ---------------------------------------------------------------------------------------------- DuckDB runs

def _con():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE a AS SELECT * FROM (VALUES (1, 'x', 1.50), (1, 'x', 1.50)) t(id, Name, amt)")
    con.execute("CREATE TABLE b AS SELECT * FROM (VALUES ('y', 2, 'e'), ('x', 1, NULL)) t(NAME, id, extra)")
    con.execute("CREATE TABLE c AS SELECT * FROM (VALUES (3, 'z', 2.50)) t(id, Name, amt)")
    return con


def _run(con, sql):
    cur = con.execute(sql)
    return [c[0] for c in cur.description], sorted(map(repr, cur.fetchall()))


@pytest.mark.parametrize("kw,columns,rows", [
    ({}, ["id", "Name", "amt", "extra"],
     ["(1, 'x', Decimal('1.50'), None)", "(1, 'x', Decimal('1.50'), None)", "(1, 'x', None, None)",
      "(2, 'y', None, 'e')"]),
    ({"preserve": False}, ["id", "Name", "amt", "extra"],
     ["(1, 'x', Decimal('1.50'), None)", "(1, 'x', None, None)", "(2, 'y', None, 'e')"]),
    ({"keep": "common", "source": "src"}, ["id", "Name", "src"],
     ["(1, 'x', 'A')", "(1, 'x', 'A')", "(1, 'x', \"B's\")", "(2, 'y', \"B's\")"]),
    ({"match": "position", "keep": "common", "on": "ignore", "stack": ["in1"]}, ["NAME", "id", "extra"],
     ["('1', 'x', '1.50')", "('1', 'x', '1.50')", "('x', '1', None)", "('y', '2', 'e')"]),
    ({"match": "manual", "mapping": [{"output": "key", "sources": {"in0": "id", "in1": "id"}},
                                     {"output": "label", "sources": {"in0": "Name", "in1": ""}}]},
     ["key", "label"], ["(1, 'x')", "(1, 'x')", "(1, None)", "(2, None)"]),
])
def test_duckdb_runs(kw, columns, rows):
    con = _con()
    assert _run(con, render("duckdb", args(**kw))) == (columns, sorted(rows))


def test_duckdb_projections_match_native_by_name():
    """The projections (what Databricks gets) and DuckDB's own UNION ALL BY NAME give the same columns and rows."""
    con = _con()
    native = render("duckdb", args(relations=("a", "b", "c"), labels=("A", "B", "C"), cols=(A, B, A)))
    projected = render("databricks", args(relations=("a", "b", "c"), labels=("A", "B", "C"), cols=(A, B, A)))
    assert "BY NAME" in native and "BY NAME" not in projected
    assert _run(con, native) == _run(con, projected.replace("`", '"'))
