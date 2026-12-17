"""Regex: string arguments must read back exactly as the user typed them."""
import pytest
from dataclasses import replace
from jinja2 import Environment

from prophecy.cb.sql.Component import BasicMacroProperties, MacroParameter

ORDINARY_CALL = (
    "{{ prophecy_basics.Regex(['src'],[],'','text','[0-9]+','replace',false,false,'#',true,"
    "'splitColumns',1,'dropExtraWithoutWarning','generated','regex_match',false,'_replaced') }}"
)


def typed_properties(gem, **overrides):
    props = gem.RegexProperties(selectedColumnName="text", relation_name=["src"], regexExpression="[0-9]+",
                                replacementText="#", copyUnmatchedText=True)
    return replace(props, **overrides)


def jinja_args(call):
    call_node = Environment().parse(call).body[0].nodes[0]
    return [arg.as_const() for arg in call_node.args]


@pytest.mark.parametrize("typed", ["it's", "\\b[A-Z]{2,}\\b", "<\\1>", "a\\\\b", "first\nsecond"])
def test_generated_code_gives_back_what_was_typed(reopen, typed):
    gem, props = reopen(ORDINARY_CALL)
    code = gem.apply(replace(props, regexExpression=typed, replacementText=typed))
    args = jinja_args(code)
    assert args[4] == typed
    assert args[8] == typed


@pytest.mark.parametrize("typed", ["it's", "\\b[A-Z]{2,}\\b", "<\\1>", "a\\\\b", "first\nsecond", "'[a-z]+'"])
def test_reopened_code_shows_what_was_typed(reopen, typed):
    gem, props = reopen(ORDINARY_CALL)
    code = gem.apply(replace(props, regexExpression=typed, replacementText=typed))
    _, reopened = reopen(code)
    assert reopened.regexExpression == typed
    assert reopened.replacementText == typed


@pytest.mark.parametrize("typed", ["'[a-z]+'", "O'Neil\\1", "\\b[A-Z]{2,}\\b", "a\\\\b", "first\nsecond"])
def test_saved_state_keeps_raw_values_unchanged(reopen, saved_state, typed):
    gem, props = reopen(ORDINARY_CALL)
    typed = replace(props, regexExpression=typed, replacementText=typed)
    assert saved_state.load(gem, saved_state.unload(gem, typed)) == typed


def test_code_written_by_older_versions_shows_what_it_ran(reopen):
    legacy = ORDINARY_CALL.replace("'[0-9]+'", "'it''s'").replace("'#'", "'\\b'")
    _, props = reopen(legacy)
    assert props.regexExpression == "its"
    assert props.replacementText == "\x08"


def test_call_without_trailing_arguments_loads_with_defaults(reopen):
    call = "{{ prophecy_basics.Regex(['src'],[],'','text','[0-9]+','replace') }}"
    gem, props = reopen(call)
    defaults = gem.RegexProperties()
    assert props.regexExpression == "[0-9]+"
    assert props.replacementText == defaults.replacementText
    assert props.tokenizeOutputMethod == defaults.tokenizeOutputMethod
    assert props.noOfColumns == defaults.noOfColumns
    assert props.replaceOutputSuffix == defaults.replaceOutputSuffix
    assert props.caseInsensitive is False


def test_ordinary_configuration_generates_the_same_code_as_before(reopen):
    gem, props = reopen(ORDINARY_CALL)
    assert gem.apply(typed_properties(gem)) == ORDINARY_CALL
