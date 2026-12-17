"""FindDuplicates: loadProperties must read every way a call can be written."""
import json
from dataclasses import replace

SINGLE_QUOTED = ("{{ prophecy_basics.FindDuplicates(['source'],['city'],'equal_to','custom_group_count',"
                 "'2','','','selectedCols',['id', 'city'],[]) }}")
DOUBLE_QUOTED = ("{{ prophecy_basics.FindDuplicates(['source'],['city'],\"equal_to\",\"custom_group_count\","
                 "\"2\",\"\",\"\",\"selectedCols\",['id', 'city'],[]) }}")
NUMERIC = ("{{ prophecy_basics.FindDuplicates(['source'],['city'],'equal_to','custom_group_count',"
           "2,'','','selectedCols',['id', 'city'],[]) }}")


def test_double_quoted_values_load_like_single_quoted(reopen):
    _, single = reopen(SINGLE_QUOTED)
    _, double = reopen(DOUBLE_QUOTED)
    assert double == single
    assert double.output_type == "custom_group_count"


def test_numeric_literal_loads_as_text(reopen):
    _, props = reopen(NUMERIC)
    assert props.grouped_count_rownum == "2"


def test_missing_parameters_load_their_defaults(reopen, saved_state):
    gem, props = reopen(SINGLE_QUOTED)
    values = saved_state.unload(gem, props)
    for name in ("output_type", "generationMethod", "lower_limit", "column_group_rownum_condition"):
        del values[name]
    loaded = saved_state.load(gem, values)
    assert loaded.output_type == "unique"
    assert loaded.generationMethod == "allCols"
    assert loaded.lower_limit == ""
    assert loaded.column_group_rownum_condition == ""


def test_a_call_has_no_schema_so_it_loads_empty(reopen):
    _, props = reopen(SINGLE_QUOTED)
    assert props.schema == ""


def test_saved_state_loads_back_equal(reopen, saved_state):
    gem, props = reopen(SINGLE_QUOTED)
    props = replace(props, schema=json.dumps([{"name": "id"}, {"name": "city"}]))
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_value_with_single_quote_survives_apply_and_reopen(reopen):
    gem, props = reopen(SINGLE_QUOTED)
    quoted = replace(props, column_group_rownum_condition="it's",
                     schema=json.dumps([{"name": "id"}, {"name": "city"}]))
    _, reopened = reopen(gem.apply(quoted))
    assert reopened.column_group_rownum_condition == "it's"


def test_ordinary_values_generate_the_same_call_text_as_before(reopen):
    gem, props = reopen(SINGLE_QUOTED)
    props = replace(props, schema=json.dumps([{"name": "id"}, {"name": "city"}]))
    assert gem.apply(props) == SINGLE_QUOTED
