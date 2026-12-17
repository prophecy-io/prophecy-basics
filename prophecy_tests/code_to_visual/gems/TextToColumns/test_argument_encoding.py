"""TextToColumns: the macro receives exactly what the form holds.

apply() writes the arguments as Jinja string literals, and Jinja decodes
backslash escapes inside them. These tests render the generated call with
jinja2 and look at the values the macro would get.
"""
from dataclasses import replace

import pytest

jinja2 = pytest.importorskip("jinja2")

CALL = ("{{ prophecy_basics.TextToColumns(['src'],'full_name',%s,'splitColumns',2,"
        "'Leave extra in last column','root','generated','generated_column') }}")
TAB, NEWLINE = "\t", "\n"
TRICKY = ["", "\\", "\\\\", "\\\\t", "a\\", "\\'", "\\\"", "'", '"', "x''", "it's", '\\"', "\\t\\", "\\N", "\\x"]


def macro_args(code):
    seen = []
    env = jinja2.Environment()
    env.from_string(code).render(prophecy_basics=type("P", (), {"TextToColumns": staticmethod(lambda *a: seen.append(a) or "")}))
    return seen[0]


def reopened_args(reopen, text):
    gem, props = reopen(text)
    return macro_args(gem.apply(props))


@pytest.fixture
def form(project):
    cls = project.gems[("prophecy_basics", "TextToColumns")].properties_cls
    return lambda **kw: cls(**{"columnNames": "full_name", "relation_name": ["src"], "split_strategy": "splitColumns",
                               "noOfColumns": 2, **kw})


@pytest.fixture
def gem(project):
    return project.gems[("prophecy_basics", "TextToColumns")].instance


@pytest.mark.parametrize("typed, received", [
    ("\\b", "\\b"),
    ('"', '"'),
    ("\\", "\\"),
    ("\\d+", "\\d+"),
    ("\\s|;", "\\s|;"),
    ("\\(\\d+\\)", "\\(\\d+\\)"),
    ("[,;]", "[,;]"),
    ("\\t", TAB),
    ("\\n", NEWLINE),
    ("|", "\\|"),
    (" - ", " \\- "),
])
def test_macro_receives_the_delimiter_that_was_typed(gem, form, typed, received):
    assert macro_args(gem.apply(form(delimiter=typed)))[2] == received


def test_macro_receives_names_with_quotes(gem, form):
    args = macro_args(gem.apply(form(delimiter=",", splitColumnPrefix="it's", splitColumnSuffix="x'",
                                     splitRowsColumnName="a'b")))
    assert args[6:9] == ("it's", "x'", "a'b")


@pytest.mark.parametrize("text", TRICKY)
def test_every_string_survives_apply_then_reopen(reopen, form, text):
    props = form(delimiter="\\" + text, columnNames=text, splitColumnPrefix=text,
                 splitColumnSuffix=text, splitRowsColumnName=text)
    gem, _ = reopen(CALL % "','")
    reloaded = reopen(gem.apply(props))[1]
    assert reloaded == props


def test_single_quoted_pipe_written_by_hand_loads_as_a_pipe(reopen):
    _, props = reopen(CALL % "'|'")
    assert props.delimiter == "|"


def test_missing_arguments_load_with_defaults(reopen):
    gem, props = reopen("{{ prophecy_basics.TextToColumns(['src'],'full_name') }}")
    assert (props.delimiter, props.noOfColumns, props.splitColumnPrefix, props.splitRowsColumnName,
            props.leaveExtraCharLastCol, props.split_strategy) == ("", 1, "root", "generated_column",
                                                                  "Leave extra in last column", "")


@pytest.mark.parametrize("old", [
    '"\\(\\d+\\)"', '"[,;]"', '"\\|"', '"\\."', '"\\t"', '"\\n"', '"\\d+"', '"\\s|;"', '" "', '" \\- "',
])
def test_calls_written_by_the_old_apply_regenerate_the_same_macro_arguments(reopen, old):
    assert reopened_args(reopen, CALL % old) == macro_args(CALL % old)


def test_escaped_dot_still_reopens_as_a_plain_dot(reopen):
    _, props = reopen(CALL % '"\\."')
    assert props.delimiter == "."


def test_input_name_with_an_apostrophe_reopens(reopen, form):
    gem, _ = reopen(CALL % "','")
    props = form(delimiter=",", relation_name=["user's_table"])
    assert reopen(gem.apply(props))[1].relation_name == ["user's_table"]
