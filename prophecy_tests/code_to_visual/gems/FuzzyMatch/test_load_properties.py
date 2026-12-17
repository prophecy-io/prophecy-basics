"""FuzzyMatch: loadProperties accepts hand-written calls and saved state keeps every match field."""
from dataclasses import replace

MATCH = "[{'columnName': 'name', 'matchFunction': 'name'}]"
NO_OPTIONAL_ARGS = f"{{{{ prophecy_basics.FuzzyMatch(['src'], 'PURGE', '', 'id', {MATCH}) }}}}"
DOUBLE_QUOTED_MODE = f"{{{{ prophecy_basics.FuzzyMatch(['src'], \"PURGE\", '', 'id', {MATCH}, 80, false) }}}}"
WHOLE_THRESHOLD = f"{{{{ prophecy_basics.FuzzyMatch(['src'], 'PURGE', '', 'id', {MATCH}, '80', false) }}}}"
DECIMAL_THRESHOLD = f"{{{{ prophecy_basics.FuzzyMatch(['src'], 'PURGE', '', 'id', {MATCH}, 80.5, false) }}}}"


def test_omitted_optional_args_load_as_macro_defaults(reopen):
    _, props = reopen(NO_OPTIONAL_ARGS)
    assert (props.matchThresholdPercentage, props.includeSimilarityScore, props.sourceIdCol) == (0, False, "")


def test_omitted_optional_args_regenerate_the_call_with_defaults(reopen):
    gem, props = reopen(NO_OPTIONAL_ARGS)
    assert gem.apply(props) == (
        "{{ prophecy_basics.FuzzyMatch(['src'],'PURGE','','id',"
        "[{'columnName': 'name', 'matchFunction': 'name'}],0,false) }}")


def test_double_quoted_mode_loads_without_quotes(reopen):
    _, props = reopen(DOUBLE_QUOTED_MODE)
    assert props.mode == "PURGE"


def test_whole_number_threshold_stays_an_int(reopen):
    gem, props = reopen(WHOLE_THRESHOLD)
    assert props.matchThresholdPercentage == 80
    assert isinstance(props.matchThresholdPercentage, int)
    assert ",80,false" in gem.apply(props)


def test_decimal_threshold_is_kept(reopen):
    _, props = reopen(DECIMAL_THRESHOLD)
    assert props.matchThresholdPercentage == 80.5


def test_record_id_with_a_quote_is_written_so_it_loads_back(reopen):
    gem, props = reopen(NO_OPTIONAL_ARGS)
    code = gem.apply(replace(props, recordIdCol="o'id"))
    assert "'o\\'id'" in code
    _, reloaded = reopen(code)
    assert reloaded.recordIdCol == "o'id"


def test_record_id_with_a_backslash_is_written_so_it_loads_back(reopen):
    gem, props = reopen(NO_OPTIONAL_ARGS)
    _, reloaded = reopen(gem.apply(replace(props, recordIdCol="a\\b")))
    assert reloaded.recordIdCol == "a\\b"


def test_saved_state_keeps_match_fields_when_one_has_no_column(reopen, saved_state):
    gem, props = reopen(NO_OPTIONAL_ARGS)
    blank = replace(props.matchFields[0], columnName=None)
    named = replace(props.matchFields[0], columnName="phone")
    props = replace(props, matchFields=[blank, named])
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props


def test_saved_state_keeps_match_fields_when_one_column_is_empty(reopen, saved_state):
    gem, props = reopen(NO_OPTIONAL_ARGS)
    blank = replace(props.matchFields[0], columnName="")
    named = replace(props.matchFields[0], columnName="phone")
    props = replace(props, matchFields=[blank, named])
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props
