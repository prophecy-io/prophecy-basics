"""Regex: validate() reports configurations that cannot run or that would clash with input columns."""
import json
import sys
from dataclasses import replace
from types import SimpleNamespace

import pytest
from prophecy.cb.server.base.ComponentBuilderBase import SeverityLevelEnum

CODE = ("{{ prophecy_basics.Regex(['src'], [], '', 'text', '[0-9]+', 'replace', false, false, '#', false, "
        "'splitColumns', 1, 'dropExtraWithoutWarning', 'g', 'm', false, '_r') }}")
SCHEMA = json.dumps([{"name": "id", "dataType": "Integer"}, {"name": "text", "dataType": "String"}])
PATH = "component.properties."


@pytest.fixture
def check(reopen):
    gem, base = reopen(CODE)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[SimpleNamespace(name="Regex")],
                              projectName="prophecy_basics")

    def _check(**changes):
        props = replace(base, **{"selectedColumnName": "text", "regexExpression": "[0-9]+", "schema": SCHEMA, **changes})
        found = gem.validate(context, SimpleNamespace(properties=props))
        return [(d.path.removeprefix(PATH), d.severity) for d in found]

    return _check


@pytest.fixture
def parse_columns(reopen):
    gem, _ = reopen(CODE)
    column_parse = sys.modules[type(gem).__module__].ColumnParse
    return lambda *names: [column_parse(columnName=name, dataType="string", rgxExpression="(\\d+)") for name in names]


def test_valid_configuration_has_no_diagnostics(check):
    assert check() == []


def test_removed_column_is_reported_even_when_its_name_is_a_schema_keyword(check):
    assert check(selectedColumnName="name") == [("selectedColumnName", SeverityLevelEnum.Error)]


def test_schema_that_is_not_json_skips_the_column_check(check):
    assert check(schema="not json") == []


def test_parse_with_a_regex_without_groups_is_an_error(check, parse_columns):
    assert check(outputMethod="parse", regexExpression="[0-9]+", parseColumns=parse_columns("year")) == [
        ("regexExpression", SeverityLevelEnum.Error)]


def test_parse_without_output_columns_is_an_error(check):
    assert check(outputMethod="parse", regexExpression="(\\d+)", parseColumns=[]) == [
        ("parseColumns", SeverityLevelEnum.Error)]


def test_parse_column_with_an_empty_name_is_an_error(check, parse_columns):
    assert check(outputMethod="parse", regexExpression="(\\d+)", parseColumns=parse_columns("")) == [
        ("parseColumns", SeverityLevelEnum.Error)]


def test_tokenize_without_an_output_root_name_is_an_error(check):
    assert check(outputMethod="tokenize", outputRootName="") == [("outputRootName", SeverityLevelEnum.Error)]


def test_tokenize_into_zero_columns_is_an_error(check):
    assert check(outputMethod="tokenize", tokenizeOutputMethod="splitColumns", noOfColumns=0) == [
        ("noOfColumns", SeverityLevelEnum.Error)]


def test_match_without_an_output_column_name_is_an_error(check):
    assert check(outputMethod="match", matchColumnName="") == [("matchColumnName", SeverityLevelEnum.Error)]


def test_duplicate_parse_column_names_are_a_warning(check, parse_columns):
    assert check(outputMethod="parse", regexExpression="(\\d+)(\\d+)",
                 parseColumns=parse_columns("year", "year")) == [("parseColumns", SeverityLevelEnum.Warning)]


def test_replace_output_clashing_with_an_input_column_is_a_warning(check):
    assert check(replaceOutputSuffix="_x", schema=json.dumps([{"name": "text"}, {"name": "TEXT_x"}])) == [
        ("replaceOutputSuffix", SeverityLevelEnum.Warning)]


def test_tokenize_column_clashing_with_an_input_column_is_a_warning_in_any_case(check):
    assert check(outputMethod="tokenize", tokenizeOutputMethod="splitColumns", noOfColumns=2,
                 outputRootName="part",
                 schema=json.dumps([{"name": "text"}, {"name": "PART2"}])) == [
        ("outputRootName", SeverityLevelEnum.Warning)]


def test_split_rows_output_named_token_position_is_a_warning(check):
    assert check(outputMethod="tokenize", tokenizeOutputMethod="splitRows", outputRootName="Token_Position") == [
        ("outputRootName", SeverityLevelEnum.Warning)]
