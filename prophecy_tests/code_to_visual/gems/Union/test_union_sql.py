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
    ("snowflake", {}, "SELECT * FROM a\nUNION ALL BY NAME SELECT * FROM b"),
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
    ("snowflake", {"source": "src"},
     "SELECT *, 'A' AS \"src\" FROM a\nUNION ALL BY NAME SELECT *, 'B''s' AS \"src\" FROM b"),
    ("bigquery", {"source": "src"},
     "SELECT *, 'A' AS `src` FROM a\nFULL UNION ALL BY NAME SELECT *, 'B\\'s' AS `src` FROM b"),
    ("databricks", {"match": "manual", "mapping": [{"output": "k", "sources": {"in0": "id", "in1": ""}}],
                    "stack": ["in1"], "source": "src"},
     "SELECT NULL AS `k`, 'B\\'s' AS `src` FROM b\nUNION ALL SELECT `id` AS `k`, 'A' AS `src` FROM a"),
])
def test_sql(dialect, kw, sql):
    assert render(dialect, args(**kw)) == sql


# ---------------------------------------------------------------------------------------------- stacking order

@pytest.mark.parametrize("dialect,kw,sql", [
    # projections: the stacked-first input (b) is projected onto the first port's (a's) names
    ("databricks", {"match": "position", "on": "warn"},
     "SELECT `NAME` AS `id`, `id` AS `Name`, `extra` AS `amt` FROM b\n"
     "UNION ALL SELECT `id` AS `id`, `Name` AS `Name`, `amt` AS `amt` FROM a"),
    ("databricks", {},
     "SELECT `id` AS `id`, `NAME` AS `Name`, NULL AS `amt`, `extra` AS `extra` FROM b\n"
     "UNION ALL SELECT `id` AS `id`, `Name` AS `Name`, `amt` AS `amt`, NULL AS `extra` FROM a"),
    # native forms: an empty branch of the first port leads, so the warehouse names the columns after it
    ("databricks", {"match": "position", "on": "error"},
     "SELECT * FROM a WHERE 1 = 0\nUNION ALL SELECT * FROM b\nUNION ALL SELECT * FROM a"),
    ("bigquery", {"match": "position", "on": "error", "preserve": False, "source": "src"},
     "SELECT *, 'A' AS `src` FROM a WHERE 1 = 0\nUNION DISTINCT SELECT *, 'B\\'s' AS `src` FROM b\n"
     "UNION DISTINCT SELECT *, 'A' AS `src` FROM a"),
    ("snowflake", {},
     "SELECT * FROM a WHERE 1 = 0\nUNION ALL BY NAME SELECT * FROM b\nUNION ALL BY NAME SELECT * FROM a"),
    ("bigquery", {"keep": "common"},
     "SELECT * FROM a WHERE 1 = 0\nINNER UNION ALL BY NAME SELECT * FROM b\nINNER UNION ALL BY NAME SELECT * FROM a"),
])
def test_stacking_order_keeps_the_first_ports_names(dialect, kw, sql):
    """The stacking order orders the rows only; the output names come from the inputs in port order."""
    assert render(dialect, args(stack=["in1"], **kw)) == sql
    # in port order already: no empty branch
    assert "WHERE 1 = 0" not in render(dialect, args(stack=["in0", "in1"], **kw))


def _ticket_con():
    """The ticket's inputs, cut down: customer_master_2 has name and city swapped and segment where notes is."""
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE TABLE m1 AS SELECT * FROM (VALUES (1, 'Alice', 'Boston', 'vip')) t(id, name, city, notes)")
    con.execute("CREATE TABLE m2 AS SELECT * FROM (VALUES (7, 'Miami', 'Ivan', 'retail')) t(id, city, name, segment)")
    return con


@pytest.mark.parametrize("kw", [{"on": "warn"}, {"on": "ignore"}, {"on": "error"}])
def test_duckdb_by_position_with_in1_stacked_first_keeps_in0_names(kw):
    """Regression: By position, in1 moved to the top. The columns keep in0's names, so in0's row reads
    name=Alice city=Boston (it read city=Alice name=Boston under in1's names), and in1's branch comes first."""
    con = _ticket_con()
    cols = (["id", "name", "city", "notes"], ["id", "city", "name", "segment"])
    sql = render("duckdb", args(match="position", stack=["in1"], source="src", relations=("m1", "m2"),
                                labels=("customer_master", "customer_master_2"), cols=cols, **kw))
    cur = con.execute(sql)
    assert [c[0] for c in cur.description] == ["id", "name", "city", "notes", "src"]
    assert sorted(cur.fetchall()) == [(1, "Alice", "Boston", "vip", "customer_master"),
                                      (7, "Miami", "Ivan", "retail", "customer_master_2")]
    assert sql.index("FROM m2") < sql.rindex("FROM m1")  # in1's branch first (a leading empty m1 branch adds no rows)


def test_duckdb_by_name_with_in1_stacked_first_keeps_in0_columns():
    """By name, in1 on top: the native BY NAME form keeps in0's column order and spelling, as the projections do."""
    con = _con()
    native = render("duckdb", args(stack=["in1"]))
    projected = render("databricks", args(stack=["in1"])).replace("`", '"')
    assert _run(con, native) == _run(con, projected)
    assert _run(con, native)[0] == ["id", "Name", "amt", "extra"]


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
    assert "BY NAME" in same if dialect != "databricks" else "`AMT` AS `amt`" in same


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
    ({"match": "position", "keep": "common", "on": "ignore", "stack": ["in1"]}, ["id", "Name", "amt"],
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
