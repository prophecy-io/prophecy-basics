"""Regex onChange: parseColumns follow the regex only in Parse mode and keep the user's edits."""
import sys
from dataclasses import replace

import pytest

import code_to_visual_runner as c2v

FIELDS = [{"name": "text", "dataType": {"type": "string"}}]


@pytest.fixture
def regex(project):
    return project.gems[("prophecy_basics", "Regex")]


@pytest.fixture
def column_parse(regex):
    return sys.modules[type(regex.instance).__module__].ColumnParse


def change(regex, props):
    return c2v.run_onchange(regex, props, FIELDS, ["src"])


def properties(regex, **values):
    return regex.properties_cls(selectedColumnName="text", outputMethod="parse", **values)


def rows(props):
    return [(c.columnName, c.dataType, c.rgxExpression) for c in props.parseColumns]


def test_clearing_the_regex_keeps_the_users_names_and_types(regex, column_parse):
    edited = [column_parse("year", "int", r"(\d{4})"), column_parse("label", "string", "(.*)")]
    props = properties(regex, regexExpression="", parseColumns=edited)

    assert rows(change(regex, props)) == rows(props)


def test_an_uncompilable_regex_keeps_the_rows(regex, column_parse):
    edited = [column_parse("year", "int", r"(\d{4})")]
    props = properties(regex, regexExpression=r"(\d{4", parseColumns=edited)

    assert rows(change(regex, props)) == rows(props)


def test_a_new_group_keeps_the_existing_rows_and_adds_a_default_row(regex, column_parse):
    edited = [column_parse("first", "int", "(a)"), column_parse("second", "bool", "(b)")]
    props = properties(regex, regexExpression="(a)(b)(c)", parseColumns=edited)

    assert rows(change(regex, props)) == [
        ("first", "int", "(a)"), ("second", "bool", "(b)"), ("regex_col3", "string", "(c)")]


def test_changed_group_text_updates_only_the_expression(regex, column_parse):
    edited = [column_parse("first", "int", "(a)")]
    props = properties(regex, regexExpression="(x)", parseColumns=edited)

    assert rows(change(regex, props)) == [("first", "int", "(x)")]


def test_fewer_groups_drop_the_surplus_rows(regex, column_parse):
    edited = [column_parse("first", "int", "(a)"), column_parse("second", "bool", "(b)")]
    props = properties(regex, regexExpression="(a)", parseColumns=edited)

    assert rows(change(regex, props)) == [("first", "int", "(a)")]


def test_parse_columns_are_not_rebuilt_in_replace_mode(regex, column_parse):
    edited = [column_parse("first", "int", "(a)")]
    props = replace(properties(regex, regexExpression="(x)(y)", parseColumns=edited), outputMethod="replace")

    assert rows(change(regex, props)) == [("first", "int", "(a)")]
