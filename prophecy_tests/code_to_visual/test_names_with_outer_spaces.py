"""A column whose real name starts or ends with a space can only be read with that space.

The Databricks and BigQuery variants of the macros share default__quote_identifier. It keeps the spaces of a column
name; the spaces a user types around an output name, a prefix or a suffix are still dropped, by the macros that take
them.
"""
import re
from pathlib import Path

import jinja2
import pytest

MACROS = Path(__file__).resolve().parents[2] / "macros"
FILES = ["identifier_helpers", "escape_helpers", "evaluate_expression", "MultiColumnEdit", "MultiColumnRename",
         "RunningTotal", "WeightedAverage", "DataMasking", "DataEncoderDecoder", "Regex"]


class _Return(Exception):
    pass


class Package:
    def __init__(self, warehouse):
        env = jinja2.Environment(extensions=["jinja2.ext.do", "jinja2.ext.loopcontrols"])

        def do_return(value):
            raise _Return(value)

        context = {"prophecy_basics": self, "execute": False, "return": do_return, "log": lambda *a, **k: ""}
        self._modules = [env.from_string((MACROS / f"{f}.sql").read_text()).make_module(context) for f in FILES]
        self._warehouse = warehouse

    def __getattr__(self, name):
        for candidate in (f"{self._warehouse}__{name}", f"default__{name}", name):
            for module in self._modules:
                macro = getattr(module, candidate, None)
                if macro is not None:
                    return lambda *a, **k: self._call(macro, a, k)
        raise AttributeError(name)

    @staticmethod
    def _call(macro, args, kwargs):
        try:
            return str(macro(*args, **kwargs))
        except _Return as returned:
            return returned.args[0]


def render(warehouse, macro, *args, **kwargs):
    # Spaces next to a backtick are part of a name; only line breaks and indentation are layout.
    return re.sub(r"\s*\n\s*", " ", getattr(Package(warehouse), macro)(*args, **kwargs)).strip()


both = pytest.mark.parametrize("warehouse", ["databricks", "bigquery"])


@both
@pytest.mark.parametrize("name, quoted", [
    ("total", "`total`"), ("total ", "`total `"), (" total", "` total`"), ("a b", "`a b`"),
    ("`total`", "`total`"), (" `total` ", "`total`"), ("`a b`", "`a b`"),
])
def test_quote_identifier(warehouse, name, quoted):
    assert render(warehouse, "quote_identifier", name) == quoted


@both
def test_multi_column_edit_reads_every_column_by_its_real_name(warehouse):
    sql = render(warehouse, "MultiColumnEdit", ["src"], "upper(column_value)", ["id", "decided on "], ["id"])
    assert sql == "select upper(`id`) as `id`, `decided on ` from src"


@both
def test_multi_column_rename_finds_the_column(warehouse):
    sql = render(warehouse, "MultiColumnRename", ["src"], ["due "], "editPrefixSuffix", ["id", "due "], "Prefix", "p_")
    assert sql == "select `id`, `due ` AS `p_due ` from src"


@both
@pytest.mark.parametrize("macro, args, output", [
    ("MultiColumnEdit", (["src"], "column_value", ["a "], ["a "], True, "Suffix", "_x "), "`a _x`"),
    ("MultiColumnEdit", (["src"], "column_value", ["a "], ["a "], True, "Prefix", " x_"), "`x_a `"),
    ("MultiColumnRename", (["src"], ["a"], "editPrefixSuffix", ["a"], "Suffix", "_x "), "`a_x`"),
    ("RunningTotal", (["src"], [], ["a"], " run_", []), "`run_a`"),
    ("WeightedAverage", (["src"], "a", "b", " avg ", []), "`avg`"),
    ("DataMasking", (["src"], ["a"], "", "hash", "", "", "", "", "", "prefix_suffix_substitute", "Suffix", "_x ", ""),
     "`a_x`"),
    ("DataMasking", (["src"], ["a"], "", "hash", "", "", "", "", "", "combinedHash_substitute", "", "", " h "), "`h`"),
    ("Regex", (["src"], [], "", "a", "x", "match", True, False, "", False, "splitColumns", 1, "", "r", " hit "),
     "`hit`"),
    ("Regex", (["src"], [{"columnName": " part ", "dataType": "string"}], "", "a", "(x)", "parse"), "`part`"),
])
def test_spaces_typed_around_an_output_name_are_dropped(warehouse, macro, args, output):
    assert re.search(rf"\bas {re.escape(output)}(\W|$)", render(warehouse, macro, *args), re.IGNORECASE)


def test_encoder_drops_spaces_typed_after_the_suffix():
    sql = render("databricks", "DataEncoderDecoder", ["src"], ["a"], "", "base64", "", "", "", "", "", "", "", "",
                 "Suffix", "prefix_suffix_substitute", "_x ")
    assert "AS `a_x`" in sql


warehouses = pytest.mark.parametrize("warehouse, q", [
    ("databricks", "`"), ("bigquery", "`"), ("snowflake", '"'), ("duckdb", '"')])


@warehouses
@pytest.mark.parametrize("names", [["id", "due "], ["id", " due"], [" id", "a b"], ["  id  ", "  due  "]])
def test_column_list_of_a_gem_keeps_every_name(warehouse, q, names):
    expected = ", ".join(f"{q}{name}{q}" for name in names)
    assert render(warehouse, "quote_column_list", ", ".join(names)) == expected


@warehouses
@pytest.mark.parametrize("typed", ["a,b", "a, b", "a, b,", "a,, b", "a, , b", "\n    a,\n    b\n"])
def test_column_list_typed_by_hand(warehouse, q, typed):
    assert render(warehouse, "quote_column_list", typed) == f"{q}a{q}, {q}b{q}"


@pytest.mark.parametrize("warehouse, q", [("databricks", "`"), ("bigquery", "`"), ("snowflake", '"')])
def test_masking_and_encoding_keep_the_other_columns(warehouse, q):
    others = f"{q}id{q}, {q}due {q}"
    masked = render(warehouse, "DataMasking", ["src"], ["a"], "id, due ", "hash", "", "", "", "", "",
                    "inplace_substitute", "", "", "")
    encoded = render(warehouse, "DataEncoderDecoder", ["src"], ["a"], "id, due ", "base64", "", "", "", "", "", "", "",
                     "", "", "inplace_substitute", "")
    assert others in masked and others in encoded
