"""WeightedAverage: names with quotes and backslashes survive loadProperties.

Code holds the names as escaped Jinja string literals; saved state holds them raw.
"""
from dataclasses import replace

import pytest

CODE = r"{{ prophecy_basics.WeightedAverage(['src'], 'Feb\' 24', 'w\\x', 'it\'s', []) }}"
PLAIN_CODE = "{{ prophecy_basics.WeightedAverage(['src'], 'price', 'qty', 'wa', []) }}"


def test_escaped_names_in_code_are_decoded(reopen):
    _, props = reopen(CODE)
    assert (props.valueFieldColumn, props.weightFieldColumn, props.outputFieldName) == ("Feb' 24", "w\\x", "it's")


def test_saved_name_with_trailing_apostrophe_is_kept(reopen, saved_state):
    gem, props = reopen(PLAIN_CODE)
    values = saved_state.unload(gem, replace(props, valueFieldColumn="end'"))
    assert saved_state.load(gem, values).valueFieldColumn == "end'"


def test_plain_quoted_names_in_code_load_unchanged(reopen):
    _, props = reopen(PLAIN_CODE)
    assert (props.valueFieldColumn, props.weightFieldColumn, props.outputFieldName) == ("price", "qty", "wa")


def test_missing_output_name_becomes_default(reopen, saved_state):
    gem, props = reopen(PLAIN_CODE)
    values = saved_state.unload(gem, replace(props, outputFieldName=""))
    assert saved_state.load(gem, values).outputFieldName == "WeightedAverage"


def test_saved_name_with_surrounding_spaces_is_kept(reopen, saved_state):
    gem, props = reopen(PLAIN_CODE)
    values = saved_state.unload(gem, replace(props, valueFieldColumn=" price "))
    assert saved_state.load(gem, values).valueFieldColumn == " price "


@pytest.mark.parametrize("saved_name", ["price", "Feb' 24", "w\\x", "it's"])
def test_names_saved_by_older_versions_load_unchanged(reopen, saved_state, saved_name):
    gem, _ = reopen(PLAIN_CODE)
    assert saved_state.load(gem, {"valueFieldColumn": saved_name}).valueFieldColumn == saved_name
