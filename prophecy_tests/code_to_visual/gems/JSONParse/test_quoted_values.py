"""JSONParse: quotes and backslashes in user text survive the round trip.

The text goes through a Jinja string literal when the code is generated, so
apply() must encode it and loadProperties() must decode it again.
"""
from dataclasses import replace

SAMPLE = '{"name": "O\'Brien", "q": "a\\"b", "p": "C:\\\\tmp"}'


def test_call_written_with_double_quotes_reopens(reopen):
    code = ("{{ prophecy_basics.JSONParse([\"source\"], \"json_col\", \"parseFromSampleRecord\", "
            "'{\"a\": 1}', \"\") }}")
    _, props = reopen(code)
    assert props.columnName == "json_col"
    assert props.parsingMethod == "parseFromSampleRecord"
    assert props.sampleRecord == '{"a": 1}'


def test_sample_with_quote_and_backslash_survives_generate_and_reopen(reopen):
    gem, props = reopen("{{ prophecy_basics.JSONParse(['source'], 'json_col', 'parseFromSampleRecord', '{}', '') }}")
    props = replace(props, sampleRecord=SAMPLE)
    code = gem.apply(props)
    _, reopened = reopen(code)
    assert reopened.sampleRecord == SAMPLE
    assert gem.apply(reopened) == code


def test_saved_state_keeps_raw_sample_unchanged(reopen, saved_state):
    gem, props = reopen("{{ prophecy_basics.JSONParse(['source'], 'json_col', 'parseFromSampleRecord', '{}', '') }}")
    props = replace(props, sampleRecord=SAMPLE, sampleSchema="STRUCT<a: INT COMMENT 'x'>")
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_saved_json_object_stays_a_string(reopen, saved_state):
    gem, props = reopen("{{ prophecy_basics.JSONParse(['source'], 'json_col', 'parseFromSampleRecord', '{}', '') }}")
    props = replace(props, sampleRecord='{"a": 1}')
    assert saved_state.load(gem, saved_state.unload(gem, props)).sampleRecord == '{"a": 1}'


def test_relation_name_with_apostrophe_survives_reopen(reopen, saved_state):
    gem, props = reopen("{{ prophecy_basics.JSONParse(['source'], 'json_col', 'parseFromSampleRecord', '{}', '') }}")
    props = replace(props, relation_name=["Bob's table"])
    _, reopened = reopen(gem.apply(props))
    assert reopened.relation_name == ["Bob's table"]
    assert saved_state.load(gem, saved_state.unload(gem, props)).relation_name == ["Bob's table"]


def test_saved_sample_that_is_a_json_string_keeps_its_quotes(reopen, saved_state):
    gem, props = reopen("{{ prophecy_basics.JSONParse(['source'], 'json_col', 'parseFromSampleRecord', '{}', '') }}")
    props = replace(props, sampleRecord='"hello"')
    assert saved_state.load(gem, saved_state.unload(gem, props)).sampleRecord == '"hello"'
