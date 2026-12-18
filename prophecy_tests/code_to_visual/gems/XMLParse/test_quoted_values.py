"""XMLParse: quotes and backslashes in user text survive the round trip.

The text goes through a Jinja string literal when the code is generated, so
apply() must encode it and loadProperties() must decode it again.
"""
from dataclasses import replace

SAMPLE = "<a x='1' y=\"2\"><n>O'Brien</n><p>C:\\tmp</p></a>"
BASE = "{{ prophecy_basics.XMLParse(['source'], 'xml_col', 'parseFromSampleRecord', '<a/>', '') }}"


def test_call_written_with_double_quotes_reopens(reopen):
    code = ("{{ prophecy_basics.XMLParse([\"source\"], \"xml_col\", \"parseFromSampleRecord\", "
            "'<a>1</a>', \"\") }}")
    _, props = reopen(code)
    assert props.columnName == "xml_col"
    assert props.parsingMethod == "parseFromSampleRecord"
    assert props.sampleRecord == "<a>1</a>"


def test_sample_with_quotes_and_backslash_survives_generate_and_reopen(reopen):
    gem, props = reopen(BASE)
    props = replace(props, sampleRecord=SAMPLE)
    code = gem.apply(props)
    _, reopened = reopen(code)
    assert reopened.sampleRecord == SAMPLE
    assert gem.apply(reopened) == code


def test_saved_state_keeps_raw_values_unchanged(reopen, saved_state):
    gem, props = reopen(BASE)
    props = replace(props, sampleRecord=SAMPLE, sampleSchema="STRUCT<a: INT COMMENT 'x'>")
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_relation_name_with_apostrophe_survives_reopen(reopen, saved_state):
    gem, props = reopen(BASE)
    props = replace(props, relation_name=["Bob's table"])
    _, reopened = reopen(gem.apply(props))
    assert reopened.relation_name == ["Bob's table"]
    assert saved_state.load(gem, saved_state.unload(gem, props)).relation_name == ["Bob's table"]


def test_call_missing_the_schema_argument_reopens_with_empty_schema(reopen):
    _, props = reopen("{{ prophecy_basics.XMLParse(['source'], 'xml_col', 'parseFromSampleRecord', '<a/>') }}")
    assert props.sampleSchema == ""
    assert props.sampleRecord == "<a/>"


def test_properties_with_unset_samples_reopen_without_crashing(reopen, saved_state):
    gem, props = reopen(BASE)
    props = replace(props, sampleRecord=None, sampleSchema=None)
    loaded = saved_state.load(gem, saved_state.unload(gem, props))
    assert loaded == replace(props, sampleRecord="", sampleSchema="")


def test_older_call_with_a_backslash_escape_reopens_as_jinja_reads_it(reopen):
    _, props = reopen("{{ prophecy_basics.XMLParse(['source'], 'xml_col', 'parseFromSampleRecord', '<p>a\\tb</p>', '') }}")
    assert props.sampleRecord == "<p>a\tb</p>"
