"""GenerateRows takes at most one input, and an input that is connected must have a name."""
from dataclasses import replace
from types import SimpleNamespace

import pytest

CODE = "{{ prophecy_basics.GenerateRows(['orders'], '', '1', 'value <= 10', 'value + 1', 'value', '100', 'recursive') }}"
INPUTS_KEY = "component.ports.inputs"
RELATION_KEY = "component.properties.relation_name"


@pytest.fixture
def errors_on(reopen):
    gem, props = reopen(CODE)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")

    def _errors_on(inputs, relation_name):
        component = SimpleNamespace(
            properties=replace(props, relation_name=relation_name),
            ports=SimpleNamespace(inputs=inputs),
        )
        return {d.path: d.message for d in gem.validate(context, component) if "Error" in str(d.severity)}

    return _errors_on


def test_two_inputs_are_rejected(errors_on):
    errors = errors_on([SimpleNamespace(slug="orders"), SimpleNamespace(slug="customers")], ["orders", "customers"])
    assert errors[INPUTS_KEY] == "Generate Rows takes at most one input. Remove the extra inputs."


def test_one_named_input_is_fine(errors_on):
    errors = errors_on([SimpleNamespace(slug="orders")], ["orders"])
    assert INPUTS_KEY not in errors and RELATION_KEY not in errors


def test_one_input_without_a_name_is_rejected(errors_on):
    errors = errors_on([SimpleNamespace(slug="in0")], [""])
    assert errors[RELATION_KEY] == "The input's name could not be found. Reconnect the input or give the upstream step a name."
    assert INPUTS_KEY not in errors


def test_no_input_generates_from_scratch(errors_on):
    errors = errors_on([], [])
    assert INPUTS_KEY not in errors and RELATION_KEY not in errors


def test_one_input_with_no_recorded_name_is_rejected(errors_on):
    errors = errors_on([SimpleNamespace(slug="in0")], [])
    assert RELATION_KEY in errors
