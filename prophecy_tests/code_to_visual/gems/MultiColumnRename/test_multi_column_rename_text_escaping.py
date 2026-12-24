"""MultiColumnRename: the prefix/suffix text must reach the macro exactly as typed, and reopen unchanged."""
from dataclasses import replace
from types import SimpleNamespace

import pytest
from jinja2 import Environment

CODE = ("{{ prophecy_basics.MultiColumnRename(['source'],['a'],'editPrefixSuffix',"
        "['a', 'b'],'Prefix','new_',\"\") }}")

TEXTS = {
    "apostrophe": "it's_",
    "backslash_t": "a\\tb_",
    "leading_apostrophe": "'quoted_",
    "double_quote": 'say"_',
    "accent": "é_",
    "backslash_before_quote": "a\\'b_",
    "newline_and_tab": "a\nb\tc_",
}


def macro_args(call):
    received = []
    Environment().from_string(call).render(
        prophecy_basics=SimpleNamespace(MultiColumnRename=lambda *args: received.append(args) or ""))
    return received[0]


@pytest.fixture
def prefixed(reopen):
    gem, props = reopen(CODE)
    return gem, lambda text: replace(props, editWith=text)


@pytest.mark.parametrize("text", TEXTS.values(), ids=TEXTS.keys())
def test_macro_receives_the_prefix_exactly_as_typed(prefixed, text):
    gem, with_text = prefixed
    assert macro_args(gem.apply(with_text(text)))[5] == text


@pytest.mark.parametrize("text", TEXTS.values(), ids=TEXTS.keys())
def test_reopened_code_gives_the_same_prefix(prefixed, reopen, text):
    gem, with_text = prefixed
    _, reopened = reopen(gem.apply(with_text(text)))
    assert reopened.editWith == text


def test_ordinary_prefix_generates_the_same_code_as_before(prefixed):
    gem, with_text = prefixed
    assert gem.apply(with_text("new_")) == CODE


def test_code_from_the_old_generator_still_loads(reopen):
    _, props = reopen(CODE)
    assert (props.editType, props.editWith) == ("Prefix", "new_")


def test_saved_state_keeps_the_prefix_raw(prefixed, saved_state):
    gem, with_text = prefixed
    props = with_text("it's_\\t")
    assert saved_state.load(gem, saved_state.unload(gem, props)).editWith == "it's_\\t"


def test_saved_state_with_a_quoted_prefix_loads_without_the_quotes(prefixed, saved_state):
    gem, with_text = prefixed
    values = saved_state.unload(gem, with_text("new_"))
    values["editWith"] = "'new_'"
    assert saved_state.load(gem, values).editWith == "new_"


def test_call_without_the_custom_expression_loads_with_defaults(reopen):
    _, props = reopen("{{ prophecy_basics.MultiColumnRename(['t'], ['a'], 'editPrefixSuffix', ['a','b'], 'Prefix', 'x_') }}")
    assert (props.editType, props.editWith, props.customExpression) == ("Prefix", "x_", "")


def test_call_with_only_the_required_arguments_loads_with_defaults(reopen):
    _, props = reopen("{{ prophecy_basics.MultiColumnRename(['t'], ['a'], 'editPrefixSuffix', ['a','b']) }}")
    assert (props.editType, props.editWith, props.customExpression) == ("", "", "")
