"""Sample: validate checks only the fields the form shows for the chosen sample level."""
import json
from dataclasses import replace
from types import SimpleNamespace

CODE = "{{ prophecy_basics.Sample(['source'], '[]', 'sampleDataset', [], 1002, 'firstN', 10, []) }}"
SCHEMA = json.dumps({"fields": [{"name": "town", "dataType": {"type": "string"}}]})


def validate(reopen, **changes):
    gem, props = reopen(CODE)
    sample_macro = SimpleNamespace(name="Sample")
    context = SimpleNamespace(
        dependencyProjectMacros={}, projectMacros=[sample_macro], projectName="prophecy_basics")
    component = SimpleNamespace(
        properties=replace(props, **changes),
        ports=SimpleNamespace(inputs=[SimpleNamespace(schema=SCHEMA)]))
    return [(d.path, d.message) for d in gem.validate(context, component)]


def test_valid_configuration_has_no_errors(reopen):
    assert validate(reopen) == []


def test_valid_group_configuration_has_no_errors(reopen):
    assert validate(reopen, sampleLevelSelection="sampleGroup", dataColumns=["town"]) == []


def test_stale_group_column_is_ignored_at_dataset_level(reopen):
    assert validate(reopen, sampleLevelSelection="sampleDataset", dataColumns=["city"]) == []


def test_missing_group_column_is_reported_at_group_level(reopen):
    assert validate(reopen, sampleLevelSelection="sampleGroup", dataColumns=["city"]) == [
        ("properties.dataColumns", "Data columns ['city'] are not present in input schema.")]


def test_empty_sample_size_is_reported(reopen):
    assert validate(reopen, numberN=None) == [("properties.numberN", "Sample Value is required.")]
