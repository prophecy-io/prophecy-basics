"""FindDuplicates validation: hidden fields are not checked, messages name the mode."""
import json
import sys

import pytest

COLUMNS = ["a", "b"]


@pytest.fixture
def validate(project):
    gem = project.gems[("prophecy_basics", "FindDuplicates")].instance

    def run(**props):
        from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
        from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

        schema = json.dumps([{"name": c, "dataType": "string"} for c in COLUMNS])
        component = Component(
            id="c1", component="FindDuplicates", metadata=SqlNodeMetadata(label="FindDuplicates"),
            ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=schema)], outputs=[]),
            properties=gem.FindDuplicatesProperties(schema=schema, **props))
        context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                             projectMacros=[], dependencyProjectMacros={})
        found = gem.validate(context, component)
        return [(d.path, d.message) for d in found if d.path.startswith("component.properties.")]

    module = sys.modules[type(gem).__module__]
    run.order_rule = lambda text: module.OrderByRule(module.ColumnExpr(text, "sql"), "asc")
    return run


def test_all_columns_ignores_hidden_group_by_columns(validate):
    assert validate(generationMethod="allCols", groupByColumnNames=["gone"]) == []


def test_all_columns_ignores_hidden_empty_order_row(validate):
    assert validate(generationMethod="allCols", orderByColumns=[validate.order_rule("")]) == []


def test_selected_columns_still_reports_missing_column(validate):
    problems = validate(generationMethod="selectedCols", groupByColumnNames=["gone"])
    assert [path for path, _ in problems] == ["component.properties.groupByColumnNames"]


def test_selected_columns_still_reports_empty_order_row(validate):
    problems = validate(generationMethod="selectedCols", groupByColumnNames=["a"],
                        orderByColumns=[validate.order_rule("")])
    assert [path for path, _ in problems] == ["component.properties.orderByColumns[0].expression.expression"]


def test_superscript_digit_is_not_a_whole_number(validate):
    problems = validate(generationMethod="allCols", output_type="custom_group_count",
                        column_group_rownum_condition="equal_to", grouped_count_rownum="²")
    assert [path for path, _ in problems] == ["component.properties.grouped_count_rownum"]


def test_row_number_mode_says_row_number(validate):
    problems = validate(generationMethod="allCols", output_type="custom_row_number",
                        column_group_rownum_condition="equal_to", grouped_count_rownum="x")
    assert len(problems) == 1 and "row number" in problems[0][1].lower()


def test_group_count_mode_says_group_count(validate):
    problems = validate(generationMethod="allCols", output_type="custom_group_count",
                        column_group_rownum_condition="equal_to", grouped_count_rownum="x")
    assert len(problems) == 1 and "group count" in problems[0][1].lower()


def test_empty_filter_type_gives_one_error(validate):
    problems = validate(generationMethod="allCols", output_type="custom_row_number",
                        column_group_rownum_condition="", grouped_count_rownum="")
    assert [path for path, _ in problems] == ["component.properties.column_group_rownum_condition"]


def test_equal_limits_are_accepted(validate):
    assert validate(generationMethod="allCols", output_type="custom_group_count",
                    column_group_rownum_condition="between", lower_limit="2", upper_limit="2") == []


def test_lower_above_upper_is_rejected(validate):
    problems = validate(generationMethod="allCols", output_type="custom_group_count",
                        column_group_rownum_condition="between", lower_limit="3", upper_limit="1")
    assert [m for _, m in problems] == ["Upper limit must be greater than or equal to the lower limit."]
