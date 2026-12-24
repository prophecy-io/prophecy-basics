"""MultiColumnEdit: validate reports what the user still has to fill in or fix.

The macro-existence checks of the base class need a project context and are not what is under test here.
"""
from dataclasses import replace
from types import SimpleNamespace

import pytest
from prophecy.cb.sql.MacroBuilderBase import MacroSpec

CODE = ("{{ prophecy_basics.MultiColumnEdit(['source'],\"lower(column_value)\","
        "['first_name'],['first_name'],false,'Prefix','') }}")
EXPRESSION = "component.properties.expressionToBeApplied"


@pytest.fixture
def validate(reopen, monkeypatch):
    gem, props = reopen(CODE)
    monkeypatch.setattr(MacroSpec, "validate", lambda self, context, component: [])

    def _validate(**changes):
        component = SimpleNamespace(properties=replace(props, **changes))
        return gem.validate(None, component)

    return _validate


def expression_errors(diagnostics):
    return [d for d in diagnostics if d.path == EXPRESSION and d.severity.name == "Error"]


def test_ordinary_expression_has_no_errors(validate):
    assert validate(expressionToBeApplied="upper(column_value)") == []


def test_whitespace_only_expression_asks_for_an_expression(validate):
    errors = expression_errors(validate(expressionToBeApplied="   \n\t "))
    assert len(errors) == 1
    assert "column_value" in errors[0].message


def test_empty_expression_asks_for_an_expression(validate):
    errors = expression_errors(validate(expressionToBeApplied=""))
    assert len(errors) == 1
    assert "column_value" in errors[0].message


def test_config_variable_as_the_whole_expression_is_valid(validate):
    assert expression_errors(validate(expressionToBeApplied="{{ var('my_expression') }}")) == []


@pytest.mark.parametrize("expression", [
    "column_value * {{ var('k') }}",
    "concat(column_value, '{{ var(\"x\") }}')",
    "{{ var('a') }} || column_name",
])
def test_config_variable_mixed_with_placeholders_is_an_error(validate, expression):
    errors = expression_errors(validate(expressionToBeApplied=expression))
    assert len(errors) == 1
    assert "whole expression" in errors[0].message
