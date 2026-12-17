"""Sample: string and number arguments must load from every form they arrive in.

loadProperties receives the call's source text (quotes kept) or, after a save,
the unquoted values written by unloadProperties.
"""
from dataclasses import replace


def call(mode="'randomN'", level="'sampleGroup'", number_n="10", seed="1002"):
    return (f"{{{{ prophecy_basics.Sample(['source'], '[]', {level}, ['city'], "
            f"{seed}, {mode}, {number_n}, []) }}}}")


def test_double_quoted_strings_load_without_quotes(reopen):
    _, props = reopen(call(mode='"randomN"', level='"sampleGroup"'))
    assert props.currentModeSelection == "randomN"
    assert props.sampleLevelSelection == "sampleGroup"


def test_single_quoted_strings_still_load(reopen):
    _, props = reopen(call())
    assert props.currentModeSelection == "randomN"
    assert props.sampleLevelSelection == "sampleGroup"


def test_saved_state_keeps_unquoted_strings(reopen, saved_state):
    gem, props = reopen(call())
    assert saved_state.load(gem, saved_state.unload(gem, props)) == props
    assert saved_state.unload(gem, props)["currentModeSelection"] == "randomN"


def test_none_number_n_loads_as_default(reopen):
    _, props = reopen(call(number_n="None"))
    assert props.numberN == 80


def test_decimal_number_n_loads_as_default(reopen):
    _, props = reopen(call(number_n="10.5"))
    assert props.numberN == 80


def test_boolean_number_n_loads_as_default(reopen):
    _, props = reopen(call(number_n="True"))
    assert props.numberN == 80


def test_decimal_seed_loads_as_default(reopen):
    _, props = reopen(call(seed="1.5"))
    assert props.randomSeed == 1002


def test_quoted_number_n_loads_as_number(reopen):
    _, props = reopen(call(number_n="'50'"))
    assert props.numberN == 50


def test_missing_mode_loads_as_first_n(reopen, saved_state):
    gem, props = reopen(call())
    values = saved_state.unload(gem, props)
    del values["currentModeSelection"]
    assert saved_state.load(gem, values).currentModeSelection == "firstN"
