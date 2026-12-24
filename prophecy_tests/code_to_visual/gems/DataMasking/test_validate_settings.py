"""DataMasking.validate: output settings that cannot produce a valid result."""
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

CODE = ("{{ prophecy_basics.DataMasking(['source'],['email'],'','md5','','','','',256,"
        "'prefix_suffix_substitute','Suffix','_masked','') }}")
SCHEMA = json.dumps([{"name": "id"}, {"name": "email"}, {"name": "email_masked"}, {"name": "Phone"}])


@pytest.fixture
def errors(reopen):
    gem, props = reopen(CODE)
    context = SimpleNamespace(dependencyProjectMacros={}, projectMacros=[], projectName="")

    def _errors(**changes):
        component = SimpleNamespace(properties=replace(props, schema=SCHEMA, **changes))
        return [(d.path, d.message) for d in gem.validate(context, component)
                if d.severity.name == "Error" and d.path.startswith("component.properties.")]

    return _errors


def test_valid_settings_have_no_errors(errors):
    assert errors(prefix_suffix_added="_hidden") == []


def test_combined_hash_is_rejected_for_a_method_other_than_hash(errors):
    assert errors(masking_method="sha2", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="row_hash") == [
        ("component.properties.masked_column_add_method",
         "Combined hash is only available with the hash method. Choose in place or prefix/suffix.")]


def test_combined_hash_is_accepted_for_hash(errors):
    assert errors(masking_method="hash", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="row_hash") == []


def test_new_column_with_the_name_of_an_input_column_is_rejected(errors):
    assert errors(prefix_suffix_added="_masked") == [
        ("component.properties.prefix_suffix_added",
         "New column 'email_masked' already exists in the input. Choose a different prefix or suffix.")]


def test_collision_is_compared_without_regard_to_case(errors):
    assert errors(prefix_suffix_added="_MASKED") == [
        ("component.properties.prefix_suffix_added",
         "New column 'email_MASKED' already exists in the input. Choose a different prefix or suffix.")]


def test_two_new_columns_with_the_same_name_are_rejected(errors):
    assert errors(column_names=["email", "EMAIL"], prefix_suffix_added="_x") == [
        ("component.properties.prefix_suffix_added",
         "New column 'EMAIL_x' is created more than once. Choose a different prefix or suffix.")]


def test_combined_hash_column_with_the_name_of_an_input_column_is_rejected(errors):
    assert errors(masking_method="hash", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="EMAIL") == [
        ("component.properties.combined_hash_column_name",
         "New column 'EMAIL' already exists in the input. Choose a different name.")]


@pytest.mark.parametrize("text", ["   ", " "])
def test_prefix_of_only_spaces_is_treated_as_empty(errors, text):
    assert errors(prefix_suffix_added=text) == [
        ("component.properties.prefix_suffix_option", "Enter the prefix/suffix value to be added to new column")]


def test_collision_is_not_checked_when_the_option_is_a_config_reference(errors):
    assert errors(prefix_suffix_option="{{ var('affix') }}") == []


def test_combined_hash_accepts_the_hash_method_in_any_case(errors):
    assert errors(masking_method="Hash", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="row_hash") == []


def test_combined_hash_column_with_a_config_reference_is_not_checked_against_the_input(errors):
    assert errors(masking_method="hash", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="{{ var('hash_name') }}") == []


def test_combined_hash_column_of_only_spaces_is_treated_as_empty(errors):
    assert errors(masking_method="hash", masked_column_add_method="combinedHash_substitute",
                  combined_hash_column_name="  ") == [
        ("component.properties.combined_hash_column_name", "Enter the new column name for combined hash")]
