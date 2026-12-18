"""DataQuality: a value range whose minimum is larger than its maximum is flagged.

Every non-null row would fail such a check, so the gem reports it as it does for
row_count. Only number bounds are compared; text and date bounds are left alone.
"""
import json

import pytest

import code_to_visual_runner as c2v

MESSAGE = "the minimum is larger than the maximum"


def diagnostics(project, column, data_type, min_value, max_value):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "DataQuality")].instance
    rule = type(gem).AddValidationRule(checkType="value_range", columns=[column],
                                       minValue=min_value, maxValue=max_value)
    props = type(gem).DataQualityProperties(rules=[rule])
    schema = json.dumps({"fields": c2v.port_fields([{"name": column, "dataType": data_type}])})
    component = Component(
        id="c1", component="DataQuality", metadata=SqlNodeMetadata(label="DataQuality"),
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=schema)],
                        outputs=[NodePort(id=f"out{i}", slug=f"out{i}") for i in range(3)]),
        properties=props)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    component = gem.onChange(context, component, component)
    return [d.message for d in gem.validate(context, component)
            if d.path.startswith("component.properties.rules[0]") and MESSAGE in d.message]


@pytest.mark.parametrize("data_type,min_value,max_value", [
    ("Double", "10", "1"),
    ("Double", "-5", "-10"),
    ("Double", "1.5", "1.25"),
])
def test_minimum_larger_than_maximum_is_flagged(project, data_type, min_value, max_value):
    assert len(diagnostics(project, "amount", data_type, min_value, max_value)) == 1


def test_minimum_below_maximum_is_fine(project):
    assert diagnostics(project, "amount", "Double", "1", "10") == []


def test_date_bounds_are_not_compared(project):
    assert diagnostics(project, "ship_date", "Date", "2024-02-01", "2024-01-01") == []
