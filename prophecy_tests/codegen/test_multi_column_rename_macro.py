"""Render the MultiColumnRename macros with plain Jinja2 and check what they emit.

The macro files are rendered as they are; adapter.dispatch is replaced by a
lookup of <adapter>__<name>, falling back to default__<name>, as dbt does.
`execute` is false by default, as it is when dbt parses a project, so
advancedRename keeps each column's name. Tests that need results pass a
stand-in for run_query. No warehouse connection is used.
Run: python -m pytest prophecy_tests/codegen
"""
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment

MACROS = Path(__file__).resolve().parents[2] / "macros"
ADAPTERS = {"default": "`", "duckdb": '"', "snowflake": '"'}


class MacroReturn(Exception):
    """dbt's return(): ends the macro and hands the value back unrendered."""


def macro_return(value):
    raise MacroReturn(value)


class Package:
    """prophecy_basics as dbt exposes it: dispatched helpers, with a count of unquote calls."""

    def __init__(self, adapter, run_query=None):
        env = Environment(extensions=["jinja2.ext.do", "jinja2.ext.loopcontrols"])
        self.unquote_calls = 0
        context = {"prophecy_basics": self, "execute": run_query is not None, "run_query": run_query,
                   "return": macro_return}
        self._modules = [
            env.from_string((MACROS / name).read_text()).make_module(context)
            for name in ("identifier_helpers.sql", "evaluate_expression.sql", "MultiColumnRename.sql")
        ]
        self._adapter = adapter

    def _dispatch(self, name):
        for prefix in (self._adapter, "default"):
            for module in self._modules:
                macro = getattr(module, f"{prefix}__{name}", None)
                if macro is not None:
                    return macro
        raise AttributeError(name)

    def quote_identifier(self, identifier):
        return self._dispatch("quote_identifier")(identifier)

    def unquote_identifier(self, identifier):
        self.unquote_calls += 1
        return self._dispatch("unquote_identifier")(identifier)

    def evaluate_expression(self, expression, column=""):
        return self._dispatch("evaluate_expression")(expression, column)

    def evaluate_expressions(self, expressions, fallbacks):
        macro = next(m.evaluate_expressions for m in self._modules if hasattr(m, "evaluate_expressions"))
        try:
            return macro(expressions, fallbacks)
        except MacroReturn as returned:
            return returned.args[0]

    def MultiColumnRename(self, *args):
        return self._dispatch("MultiColumnRename")(*args)


def select_list(sql):
    """The macro's SELECT with template whitespace collapsed."""
    return re.sub(r"\s+,", ",", " ".join(str(sql).split()))


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_unquote_calls_grow_linearly_with_the_column_count(adapter):
    # A CrossTab feeding this gem can produce thousands of columns. Matching each
    # schema column by scanning every rename made the calls grow with n * n, and a
    # 1958-column model took minutes to parse.
    columns = [f"c{i:04d}" for i in range(200)]
    package = Package(adapter)
    package.MultiColumnRename(["src"], columns, "editPrefixSuffix", columns, "Suffix", "_x")
    assert package.unquote_calls <= 2 * len(columns)


@pytest.mark.parametrize("adapter", ADAPTERS)
@pytest.mark.parametrize(
    "column_names, schema, edit_type, edit_with, expected",
    [
        pytest.param(["a", "b"], ["a", "b", "c"], "Suffix", "_x",
                     "{q}a{q} AS {q}a_x{q}, {q}b{q} AS {q}b_x{q}, {q}c{q}", id="unrenamed-column-kept"),
        pytest.param(["z", "y"], ["y", "z", "w"], "Prefix", "p_",
                     "{q}y{q} AS {q}p_y{q}, {q}z{q} AS {q}p_z{q}, {q}w{q}", id="schema-order"),
        pytest.param(["Amount"], ["AMOUNT"], "Suffix", "_x",
                     "{q}Amount{q} AS {q}Amount_x{q}", id="case-insensitive"),
        pytest.param(["a", "A"], ["a"], "Suffix", "_1",
                     "{q}a{q} AS {q}a_1{q}", id="first-rename-wins"),
        pytest.param(["x"], ["x", "x"], "Suffix", "_r",
                     "{q}x{q} AS {q}x_r{q}, {q}x{q} AS {q}x_r{q}", id="repeated-schema-column"),
        pytest.param([], ["a", "b"], "Suffix", "_e",
                     "{q}a{q}, {q}b{q}", id="nothing-to-rename"),
    ],
)
def test_prefix_and_suffix_renames(adapter, column_names, schema, edit_type, edit_with, expected):
    q = ADAPTERS[adapter]
    sql = Package(adapter).MultiColumnRename(["src"], column_names, "editPrefixSuffix", schema, edit_type, edit_with)
    assert select_list(sql) == f"select {expected.format(q=q)} from src"


def test_backticked_schema_column_matches_its_rename():
    sql = Package("default").MultiColumnRename(["src"], ["id"], "editPrefixSuffix", ["`id`", "name"], "Prefix", "p_")
    assert select_list(sql) == "select `id` AS `p_id`, `name` from src"


@pytest.mark.parametrize(
    "adapter, expected",
    [
        ("default", "`a` AS `a`, `b`"),
        ("duckdb", "a AS 'a', \"b\""),  # the DuckDB variant aliases advancedRename with a string literal
        ("snowflake", '"a" AS "a", "b"'),
    ],
)
def test_advanced_rename_while_parsing_keeps_the_names(adapter, expected):
    sql = Package(adapter).MultiColumnRename(["r1", "r2"], ["a"], "advancedRename", ["a", "b"], "", "",
                                             "UPPER(column_name)")
    assert select_list(sql) == f"select {expected} from r1, r2"


class Warehouse:
    """run_query for `SELECT <expr> AS <name>, ...`: answers each expression with `value(argument)`."""

    def __init__(self, value=str.upper, rows=1):
        self.queries = []
        self._value = value
        self._rows = rows

    def __call__(self, sql):
        self.queries.append(sql)
        row = [self._value(argument) for argument in re.findall(r"f\('([^']*)'\)", sql)]
        return SimpleNamespace(rows=[row] * self._rows)


ALIASES = {"default": "`{0}` AS `{1}`", "duckdb": "{0} AS '{1}'", "snowflake": '"{0}" AS "{1}"'}


def advanced_rename(adapter, warehouse, columns, expression="f(column_name)"):
    return select_list(Package(adapter, warehouse).MultiColumnRename(
        ["src"], columns, "advancedRename", columns, "", "", expression))


@pytest.mark.parametrize("adapter", ADAPTERS)
@pytest.mark.parametrize("count, queries", [(1, 1), (500, 1), (501, 2), (1956, 4)])
def test_advanced_rename_evaluates_names_in_batches(adapter, count, queries):
    # One query per column made a model with 1956 renamed columns take close to an hour to compile.
    columns = [f"c{i:04d}" for i in range(count)]
    warehouse = Warehouse()
    sql = advanced_rename(adapter, warehouse, columns)
    assert len(warehouse.queries) == queries
    expected = ", ".join(ALIASES[adapter].format(c, c.upper()) for c in columns)
    assert sql == f"select {expected} from src"


@pytest.mark.parametrize("adapter", ADAPTERS)
@pytest.mark.parametrize("value, name", [(None, "None"), (True, "True"), (7, "7"), ("  x  ", "x")])
def test_advanced_rename_renders_results_like_evaluate_expression(adapter, value, name):
    single = str(Package(adapter, Warehouse(lambda _: value)).evaluate_expression("f('a')", "a")).strip()
    assert single == name
    assert advanced_rename(adapter, Warehouse(lambda _: value), ["a"]) == f"select {ALIASES[adapter].format('a', name)} from src"


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_advanced_rename_keeps_the_names_when_the_query_returns_no_rows(adapter):
    expected = ", ".join(ALIASES[adapter].format(c, c) for c in ("a", "b"))
    assert advanced_rename(adapter, Warehouse(rows=0), ["a", "b"]) == f"select {expected} from src"


def test_advanced_rename_expression_may_end_with_a_comment():
    warehouse = Warehouse()
    advanced_rename("default", warehouse, ["a", "b"], "f(column_name) -- note")
    code = " ".join(re.sub(r"--.*", "", warehouse.queries[0]).split())
    assert code == "SELECT f('a') AS result_0, f('b') AS result_1"


@pytest.mark.parametrize("adapter", ADAPTERS)
def test_prefix_and_suffix_renames_run_no_queries(adapter):
    warehouse = Warehouse()
    Package(adapter, warehouse).MultiColumnRename(["src"], ["a"], "editPrefixSuffix", ["a"], "Prefix", "p_")
    assert warehouse.queries == []
