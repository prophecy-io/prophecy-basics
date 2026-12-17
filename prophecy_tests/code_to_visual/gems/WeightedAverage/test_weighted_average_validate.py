"""WeightedAverage: columns are only checked against the input schema once it is loaded.

The schema property is None until onChange runs, so an empty schema must not
turn every selected column into a "not present in input schema" error.
"""
import json
from dataclasses import replace

import pytest

SELECTED = dict(valueFieldColumn="price", weightFieldColumn="qty", outputFieldName="wavg",
                groupByColumnNames=["city"])
SCHEMA = [{"name": "city", "dataType": "String"}, {"name": "price", "dataType": "Double"},
          {"name": "qty", "dataType": "Integer"}]


@pytest.fixture
def validate(project):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "WeightedAverage")].instance

    def _validate(**changes):
        props = replace(gem.WeightedAverageProperties(), **changes)
        component = Component(id="c1", component="WeightedAverage", metadata=SqlNodeMetadata(label="WA"),
                              ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema="")], outputs=[]),
                              properties=props)
        context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                             projectMacros=[], dependencyProjectMacros={})
        return [(d.path, d.message) for d in gem.validate(context, component)
                if d.path.startswith("properties.")]

    return _validate


@pytest.mark.parametrize("schema", ["", None])
def test_schema_not_loaded_does_not_blame_selected_columns(validate, schema):
    assert validate(schema=schema, **SELECTED) == []


def test_loaded_schema_still_reports_missing_column(validate):
    schema = json.dumps([f for f in SCHEMA if f["name"] != "qty"])
    assert validate(schema=schema, **SELECTED) == [
        ("properties.weightFieldColumn", "Weight field is not present in input schema.")]


def test_loaded_but_empty_schema_still_reports_missing_columns(validate):
    paths = [path for path, _ in validate(schema="[]", **SELECTED)]
    assert paths == ["properties.valueFieldColumn", "properties.weightFieldColumn",
                     "properties.groupByColumnNames"]


def test_nothing_selected_still_asks_for_value_and_weight(validate):
    errors = validate(schema=json.dumps(SCHEMA), outputFieldName="wavg")
    assert [message for _, message in errors] == ["Select a value field.", "Select a weight field."]
