"""MultiColumnEdit: the column list must survive loadProperties on its own.

The code carries the columns as the macro's allColumnNames, without data types;
saved state carries them as schema JSON with data types.
"""
import json
from dataclasses import replace

CODE = ("{{ prophecy_basics.MultiColumnEdit(['source'],\"lower(column_value)\","
        "['first_name', 'last_name'],['first_name'],false,'Prefix','') }}")


def test_reopened_code_keeps_the_column_list(reopen):
    gem, props = reopen(CODE)
    assert json.loads(props.schema) == [{"name": "first_name"}, {"name": "last_name"}]
    assert gem.apply(props) == CODE


def test_saved_state_keeps_the_typed_schema(reopen, saved_state):
    gem, props = reopen(CODE)
    typed = replace(props, schema=json.dumps([{"name": "first_name", "dataType": "String"}]))
    assert saved_state.load(gem, saved_state.unload(gem, typed)) == typed


def test_missing_schema_is_saved_as_empty(reopen, saved_state):
    gem, props = reopen(CODE)
    assert saved_state.unload(gem, replace(props, schema=None))["schema"] == ""


def test_schema_saved_as_none_by_older_versions_loads_as_empty(reopen, saved_state):
    gem, props = reopen(CODE)
    values = saved_state.unload(gem, props)
    values["schema"] = "None"
    assert saved_state.load(gem, values).schema == ""


def test_saved_state_affix_with_quotes_loads_unchanged(reopen, saved_state):
    gem, props = reopen(CODE)
    quoted = replace(props, prefixSuffixToBeAdded="'q'")
    assert saved_state.load(gem, saved_state.unload(gem, quoted)) == quoted


def test_code_with_apostrophe_in_suffix_reopens_to_the_same_suffix(reopen):
    gem, props = reopen(CODE)
    code = gem.apply(replace(props, changeOutputFieldName=True, prefixSuffixOption="Suffix", prefixSuffixToBeAdded="_o'"))
    _, reopened = reopen(code)
    assert reopened.prefixSuffixToBeAdded == "_o'"
    assert gem.apply(reopened) == code


def test_code_with_backslash_in_prefix_reopens_to_the_same_prefix(reopen):
    gem, props = reopen(CODE)
    code = gem.apply(replace(props, changeOutputFieldName=True, prefixSuffixToBeAdded="a\\b_"))
    _, reopened = reopen(code)
    assert reopened.prefixSuffixToBeAdded == "a\\b_"
    assert gem.apply(reopened) == code


def test_code_with_config_variable_expression_regenerates_the_same_call(reopen):
    gem, props = reopen(CODE)
    code = gem.apply(replace(props, expressionToBeApplied="{{ var('k') }}"))
    _, reopened = reopen(code)
    assert reopened.expressionToBeApplied == "{{ var('k') }}"
    assert gem.apply(reopened) == code
