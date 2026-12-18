"""FuzzyMatch: validate rejects an unknown mode, a threshold outside 0..100 and a repeated match field."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

CODE = "{{ prophecy_basics.FuzzyMatch(['source'], 'PURGE', '', 'id', [], 80, false) }}"
SCHEMA = json.dumps({"fields": [{"name": "id"}, {"name": "name"}]})
THRESHOLD_ERROR = "Match threshold must be between 0 and 100."


def errors(reopen, fields=(("name", "name"),), **changes):
    gem, props = reopen(CODE)
    match_fields = [gem.AddMatchField(column, match) for column, match in fields]
    props = replace(props, matchFields=match_fields, **changes)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[SimpleNamespace(name="FuzzyMatch", parameters=[])],
                              projectName="prophecy_basics")
    component = SimpleNamespace(
        properties=props, ports=SimpleNamespace(inputs=[SimpleNamespace(schema=SCHEMA)]))
    return {d.message for d in gem.validate(context, component) if d.severity.name == "Error"}


def test_a_valid_configuration_has_no_errors(reopen):
    assert errors(reopen) == set()


def test_an_unknown_mode_is_an_error(reopen):
    assert "Unknown mode 'DEDUPE'. Choose Merge or Purge." in errors(reopen, mode="DEDUPE")


@pytest.mark.parametrize("threshold", [150, -1, None, "abc"])
def test_a_threshold_outside_0_to_100_is_an_error(reopen, threshold):
    assert THRESHOLD_ERROR in errors(reopen, matchThresholdPercentage=threshold)


@pytest.mark.parametrize("threshold", [0, 100, 80.5, "80"])
def test_the_threshold_limits_are_allowed(reopen, threshold):
    assert THRESHOLD_ERROR not in errors(reopen, matchThresholdPercentage=threshold)


def test_the_same_column_and_match_type_twice_is_an_error(reopen):
    found = errors(reopen, fields=[("name", "name"), ("name", "name")])
    assert "Match field 'name' with type 'name' is listed more than once." in found


def test_the_same_column_with_two_match_types_is_allowed(reopen):
    assert errors(reopen, fields=[("name", "name"), ("name", "exact")]) == set()
