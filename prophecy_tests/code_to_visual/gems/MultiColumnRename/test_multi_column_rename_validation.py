"""MultiColumnRename: each problem in the form is reported on the field that needs fixing."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

CODE = "{{ prophecy_basics.MultiColumnRename(['source'],['a'],'editPrefixSuffix',['a', 'b'],'Prefix','p_',\"\") }}"
SCHEMA = json.dumps([{"name": "a"}, {"name": "b"}])
COLUMNS_FIELD = "component.properties.columnNames"
METHOD_FIELD = "component.properties.renameMethod"
TYPE_FIELD = "component.properties.editType"
TEXT_FIELD = "component.properties.editWith"
EXPRESSION_FIELD = "component.properties.customExpression"
EXPRESSION_MESSAGE = "Enter an expression that uses column_name, for example concat(column_name, '_new')."


@pytest.fixture
def check(reopen):
    gem, base = reopen(CODE)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")

    def _check(**changes):
        props = replace(base, **{"schema": SCHEMA, **changes})
        diagnostics = gem.validate(context, SimpleNamespace(properties=props))
        return [(d.path, d.message) for d in diagnostics if "Project name" not in d.message]

    return _check


def test_a_valid_prefix_config_has_no_errors(check):
    assert check() == []


def test_a_valid_advanced_config_has_no_errors(check):
    assert check(renameMethod="advancedRename", editType="", editWith="",
                 customExpression="concat(column_name, '_new')") == []


def test_no_columns(check):
    assert check(columnNames=[]) == [(COLUMNS_FIELD, "Choose at least one column to rename.")]


def test_no_rename_method(check):
    assert check(renameMethod="") == [(METHOD_FIELD, "Choose a rename method.")]


def test_no_prefix_or_suffix(check):
    assert check(editType="") == [(TYPE_FIELD, "Choose Prefix or Suffix.")]


def test_no_text_to_add(check):
    assert check(editWith="") == [(TEXT_FIELD, "Enter the text to add to the column names.")]


def test_no_prefix_or_suffix_and_no_text_are_separate_errors(check):
    assert check(editType="", editWith="") == [
        (TYPE_FIELD, "Choose Prefix or Suffix."),
        (TEXT_FIELD, "Enter the text to add to the column names."),
    ]


def test_whitespace_only_text_is_missing(check):
    assert check(editWith="   ") == [(TEXT_FIELD, "Enter the text to add to the column names.")]


def test_no_expression(check):
    assert check(renameMethod="advancedRename", customExpression="") == [(EXPRESSION_FIELD, EXPRESSION_MESSAGE)]


def test_whitespace_only_expression_is_missing(check):
    assert check(renameMethod="advancedRename", customExpression=" \n ") == [(EXPRESSION_FIELD, EXPRESSION_MESSAGE)]


def test_column_not_in_the_input(check):
    assert check(columnNames=["nope"]) == [
        (COLUMNS_FIELD, "Selected columns ['nope'] are not present in input schema.")]


def test_empty_schema_is_a_warning(check):
    assert check(schema="") == [(COLUMNS_FIELD, "Input schema is empty.")]


CLASH = ("Renaming would create duplicate column names: x_a. "
         "Change the prefix or suffix, or deselect a column.")


def test_prefix_that_clashes_with_an_unselected_column(check):
    schema = json.dumps([{"name": "a"}, {"name": "X_A"}])
    assert check(columnNames=["a"], editWith="x_", schema=schema) == [(TEXT_FIELD, CLASH)]


def test_prefix_that_clashes_with_a_column_that_is_also_renamed_is_fine(check):
    schema = json.dumps([{"name": "a"}, {"name": "x_a"}])
    assert check(columnNames=["a", "x_a"], editWith="x_", schema=schema) == []


def test_prefix_that_leaves_every_name_unique_is_fine(check):
    assert check(columnNames=["a", "b"], editWith="x_") == []


def test_clash_check_is_skipped_for_a_config_column_list(check):
    schema = json.dumps([{"name": "a"}, {"name": "x_a"}])
    assert check(columnNames=["{{ var('cols') }}"], editWith="x_", schema=schema) == []


def test_columns_that_differ_only_in_case_are_not_a_clash(check):
    schema = json.dumps([{"name": "a"}, {"name": "A"}, {"name": "B"}])
    assert check(columnNames=["a"], editWith="x_", schema=schema) == []
