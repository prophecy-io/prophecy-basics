"""MultiColumnEdit: validate() rejects selections and new names the macro would get wrong."""
import json
from types import SimpleNamespace

import pytest


@pytest.fixture
def validate(project):
    gem = project.gems[("prophecy_basics", "MultiColumnEdit")].instance
    context = SimpleNamespace(
        projectName="prophecy_basics",
        projectMacros=[SimpleNamespace(name="MultiColumnEdit")],
        dependencyProjectMacros={},
    )

    def _validate(columns, input_columns, new_names=None, option="Prefix", text=""):
        props = gem.MultiColumnEditProperties(
            columnNames=columns,
            schema=json.dumps([{"name": name} for name in input_columns]),
            expressionToBeApplied="column_value",
            changeOutputFieldName=new_names is not None or bool(text),
            prefixSuffixOption=option,
            prefixSuffixToBeAdded=text,
        )
        return gem.validate(context, SimpleNamespace(properties=props))

    return _validate


def errors(diagnostics, path):
    return [d.message for d in diagnostics if d.path == path and "Error" in str(d.severity)]


NEW_NAMES = "component.properties.prefixSuffixToBeAdded"
SELECTION = "component.properties.columnNames"


def test_prefix_that_makes_an_existing_column_is_an_error(validate):
    found = errors(validate(["x"], ["x", "new_x"], text="new_"), NEW_NAMES)
    assert len(found) == 1
    assert "'new_x'" in found[0] and "'x'" in found[0]


def test_suffix_that_gives_two_columns_the_same_name_is_an_error(validate):
    found = errors(validate(["a", "A"], ["a", "A"], option="Suffix", text="_"), NEW_NAMES)
    assert len(found) == 1
    assert "'A_'" in found[0]


def test_clash_is_found_ignoring_case(validate):
    assert errors(validate(["X"], ["X", "NEW_X"], text="new_"), NEW_NAMES)
    assert errors(validate(["x"], ["x", "NEW_X"], text="new_"), NEW_NAMES)


def test_whitespace_only_suffix_clashes_with_the_original(validate):
    assert errors(validate(["x"], ["x"], option="Suffix", text=" "), NEW_NAMES)


def test_distinct_new_names_are_fine(validate):
    assert errors(validate(["x", "y"], ["x", "y"], text="new_"), NEW_NAMES) == []


def test_names_are_not_generated_when_output_names_are_unchanged(validate):
    assert errors(validate(["x"], ["x", "new_x"]), NEW_NAMES) == []


def test_selection_that_differs_only_in_case_is_an_error_naming_both(validate):
    found = errors(validate(["Country"], ["country"]), SELECTION)
    assert found == ["Column 'Country' is called 'country' in the input. Select it again."]


def test_case_only_mismatch_is_allowed_when_adding_new_columns(validate):
    assert errors(validate(["Country"], ["country"], text="new_"), SELECTION) == []


def test_exact_match_is_fine(validate):
    assert errors(validate(["country"], ["country", "Country"]), SELECTION) == []


def test_column_missing_from_the_input_keeps_the_existing_error(validate):
    found = errors(validate(["nope"], ["country"]), SELECTION)
    assert found == ["Selected columns ['nope'] are not present in input schema."]
