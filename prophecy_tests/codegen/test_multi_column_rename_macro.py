"""Render the MultiColumnRename macros with plain Jinja2 and check what they emit.

The macro files are rendered as they are; adapter.dispatch is replaced by a
lookup of <adapter>__<name>, falling back to default__<name>, as dbt does.
`execute` is false, as it is when dbt parses a project, so advancedRename
keeps each column's name. No warehouse connection is used.
Run: python -m pytest prophecy_tests/codegen
"""
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from jinja2 import Environment

MACROS = Path(__file__).resolve().parents[2] / "macros"
ADAPTERS = {"default": "`", "duckdb": '"', "snowflake": '"'}


class Package:
    """prophecy_basics as dbt exposes it: dispatched helpers, with a count of unquote calls."""

    def __init__(self, adapter):
        env = Environment(extensions=["jinja2.ext.do", "jinja2.ext.loopcontrols"])
        self.unquote_calls = 0
        context = {"prophecy_basics": self, "execute": False}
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
