import json

import pytest

NO_UPSTREAM = "is not connected to a named upstream step"


def build(project, labels, schemas=None):
    from prophecy.cb.sql.Component import (
        Component, NodePort, NodePorts, SqlNodeMetadata)
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "UnionByName")].instance
    default = json.dumps({"fields": [{"name": "id", "dataType": {"type": "integer"}}]})
    schemas = schemas if schemas is not None else [default] * len(labels)
    inputs, nodes, connections = [], {}, []
    for i, (label, schema) in enumerate(zip(labels, schemas)):
        inputs.append(NodePort(id=f"in{i}", slug=f"in{i}", schema=schema))
        if label is not None:
            nodes[f"node{i}"] = SqlNodeMetadata(label=label)
            connections.append(NodeConnection(
                id=f"conn{i}", source=f"node{i}", sourcePort="out0",
                target="c1", targetPort=f"in{i}"))
    props = gem.UnionByNameProperties(relation_name=[l or "" for l in labels])
    component = Component(
        id="c1", component="UnionByName", metadata=SqlNodeMetadata(label="UnionByName"),
        ports=NodePorts(inputs=inputs, outputs=[]), properties=props)
    context = SqlContext(
        graph=SqlGraph(connections=connections, nodes=nodes),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return gem, context, component


def unconnected_messages(gem, context, component):
    return [d.message for d in gem.validate(context, component) if NO_UPSTREAM in d.message]


def test_input_without_upstream_name_is_reported_by_number(project):
    gem, context, component = build(project, ["orders", None])
    messages = unconnected_messages(gem, context, component)
    assert len(messages) == 1
    assert messages[0].startswith("Input 2 ")
    diagnostic = next(d for d in gem.validate(context, component) if NO_UPSTREAM in d.message)
    assert diagnostic.severity.name == "Error"


def test_whitespace_name_is_reported(project):
    gem, context, component = build(project, ["orders", "  "])
    assert len(unconnected_messages(gem, context, component)) == 1


def test_named_inputs_have_no_such_diagnostic(project):
    gem, context, component = build(project, ["orders_2024", "orders_2025"])
    assert unconnected_messages(gem, context, component) == []


def test_missing_schema_error_names_the_input(project):
    gem, context, component = build(project, ["orders_2024", "orders_2025"], [
        json.dumps({"fields": [{"name": "id", "dataType": {"type": "integer"}}]}), None])
    with pytest.raises(ValueError) as err:
        gem.onChange(context, component, component)
    assert "Input 2" in str(err.value)
    assert "in1" in str(err.value)


def test_plain_string_data_type_does_not_crash(project):
    schema = json.dumps({"fields": [{"name": "id", "dataType": "string"}]})
    gem, context, component = build(project, ["a", "b"], [schema, schema])
    result = gem.onChange(context, component, component)
    assert json.loads(result.properties.schemas[0]) == [{"name": "id", "dataType": "string"}]
