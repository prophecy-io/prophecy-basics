"""Tests for the prefix option in MultiColumnEdit gem."""

import pytest
from unittest.mock import Mock
from MultiColumnEdit import MultiColumnEdit


@pytest.fixture
def create_gem():
    def _create(prefix_suffix_option):
        gem = MultiColumnEdit()
        gem.props = Mock()
        gem.props.columnNames = ["a"]
        gem.props.changeOutputFieldName = True
        gem.props.expressionToBeApplied = "upper(column_value)"
        gem.props.prefixSuffixOption = prefix_suffix_option
        gem.props.prefixSuffixToBeAdded = "new_"
        return gem
    return _create


@pytest.mark.parametrize("option", ["Prefix", "prefix", "PREFIX"])
def test_prefix_option_in_any_case_adds_a_prefix(spark, create_gem, option):
    df = spark.createDataFrame([("x",)], ["a"])

    result = create_gem(option).applyPython(spark, df)

    assert result.columns == ["a", "new_a"]
    assert result.collect()[0].new_a == "X"


def test_other_option_adds_a_suffix(spark, create_gem):
    df = spark.createDataFrame([("x",)], ["a"])

    result = create_gem("Suffix").applyPython(spark, df)

    assert result.columns == ["a", "anew_"]
