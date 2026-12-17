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


def test_group_level_without_columns_is_reported(reopen):
    assert validate(reopen, sampleLevelSelection="sampleGroup", dataColumns=[]) == [
        ("properties.dataColumns",
         "Choose at least one grouping column, or switch Sampling Level to 'Sample from Entire Dataset'.")]


def test_percent_must_be_above_zero(reopen):
    assert validate(reopen, currentModeSelection="nPercent", numberN=0) == [
        ("properties.numberN", "Sample Value must be greater than 0 percent.")]
    assert validate(reopen, currentModeSelection="randomNPercent", numberN=-5) == [
        ("properties.numberN", "Sample Value must be greater than 0 percent.")]


def test_percent_above_100_is_a_warning(reopen):
    assert validate(reopen, currentModeSelection="nPercent", numberN=150) == [
        ("properties.numberN", "Sample Value above 100 percent is treated as 100 percent.")]


def test_percent_of_100_is_allowed(reopen):
    assert validate(reopen, currentModeSelection="nPercent", numberN=100) == []


def test_skip_cannot_be_negative_but_zero_is_allowed(reopen):
    assert validate(reopen, currentModeSelection="skipN", numberN=-1) == [
        ("properties.numberN", "Sample Value must be 0 or more.")]
    assert validate(reopen, currentModeSelection="skipN", numberN=0) == []


def test_count_modes_need_at_least_one(reopen):
    for mode in ("firstN", "lastN", "randomN", "oneOfN", "oneInN"):
        assert validate(reopen, currentModeSelection=mode, numberN=0) == [
            ("properties.numberN", "Sample Value must be at least 1.")], mode
        assert validate(reopen, currentModeSelection=mode, numberN=1) == [], mode
