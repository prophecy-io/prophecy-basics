"""DataCleansing validate: the checks that guard the options before code is generated."""
import json
from dataclasses import replace

import pytest

SCHEMA = json.dumps([{"name": "name", "dataType": "String"}, {"name": "age", "dataType": "Integer"}])


@pytest.fixture
def validate(project):
    from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import DBTMacroType, MacroDefFromSqlSource, SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "DataCleansing")].instance
    macro = MacroDefFromSqlSource("DataCleansing", DBTMacroType.Macro, "", [], "", [], None)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[macro], dependencyProjectMacros={})

    def _validate(**changes):
        props = replace(gem.DataCleansingProperties(columnNames=["name"], schema=SCHEMA), **changes)
        component = Component(id="c1", component="DataCleansing", metadata=SqlNodeMetadata(label="DataCleansing"),
                              ports=NodePorts(inputs=[], outputs=[]), properties=props)
        return [(d.path, d.message, d.severity.name) for d in gem.validate(context, component)]

    return _validate


def test_valid_config_has_no_diagnostics(validate):
    assert validate(replaceNullTextFields=True, replaceNullForNumericFields=True, replaceNullNumericWith=5,
                    replaceNullDateFields=True, replaceNullTimeFields=True) == []


@pytest.mark.parametrize("value", ["1970-01-01 00:00:00", "1970-01-01 00:00:00.0", "2024-05-06 07:08:09.123456"])
def test_timestamp_with_or_without_fraction_is_accepted(validate, value):
    assert validate(replaceNullTimeFields=True, replaceNullTimeWith=value) == []


def test_invalid_timestamp_points_at_the_value_field(validate):
    assert validate(replaceNullTimeFields=True, replaceNullTimeWith="1970-01-01") == [(
        "component.properties.replaceNullTimeWith",
        "Enter a valid timestamp as YYYY-MM-DD HH:MM:SS, optionally with fractional seconds "
        "(e.g. 1970-01-01 00:00:00).",
        "Error")]


def test_invalid_date_points_at_the_value_field(validate):
    assert validate(replaceNullDateFields=True, replaceNullDateWith="01/01/1970") == [(
        "component.properties.replaceNullDateWith",
        "Enter a valid date in YYYY-MM-DD format (e.g., 1970-01-01).",
        "Error")]


def test_numeric_replacement_zero_is_accepted(validate):
    assert validate(replaceNullForNumericFields=True, replaceNullNumericWith=0) == []


@pytest.mark.parametrize("value", [None, ""])
def test_numeric_replacement_needs_a_value(validate, value):
    assert validate(replaceNullForNumericFields=True, replaceNullNumericWith=value) == [(
        "component.properties.replaceNullNumericWith",
        "Enter a number to replace null values in numeric columns.",
        "Error")]


def test_cleaning_options_without_columns_warn(validate):
    assert validate(columnNames=[], trimWhiteSpace=True) == [(
        "component.properties.columnNames",
        "Select at least one column to clean; the cleaning options are not applied to any column.",
        "Warning")]


def test_removing_null_rows_needs_no_columns(validate):
    assert validate(columnNames=[], removeRowNullAllCols=True) == []


def test_missing_columns_are_listed_as_plain_text(validate):
    assert validate(columnNames=["name", "gone", "lost"]) == [(
        "component.properties.columnNames",
        "Columns gone, lost are not in the input. Remove them from the selected columns or reconnect the input.",
        "Error")]
