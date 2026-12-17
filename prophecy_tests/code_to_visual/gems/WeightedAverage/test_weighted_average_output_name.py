"""WeightedAverage: the output name must not clash with a grouping field, and groups must be unique."""
import json
from dataclasses import replace

COLUMNS = ["city", "region", "price", "qty"]
SCHEMA = json.dumps([{"name": name, "dataType": "string"} for name in COLUMNS])


def validate(project, output_name, group_by, schema=SCHEMA):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "WeightedAverage")]
    props = replace(gem.properties_cls(), schema=schema, valueFieldColumn="price",
                    weightFieldColumn="qty", outputFieldName=output_name, groupByColumnNames=group_by)
    component = Component(id="c1", component="WeightedAverage", metadata=SqlNodeMetadata(label="WA"),
                          ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema="")], outputs=[]),
                          properties=props)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [(d.path, d.message) for d in gem.instance.validate(context, component) if d.path.startswith("properties.")]


def test_output_name_equal_to_group_field_is_rejected(project):
    errors = validate(project, "region", ["region"])
    assert [path for path, _ in errors] == ["properties.outputFieldName"]
    assert "'region'" in errors[0][1]


def test_output_name_clash_ignores_case(project):
    errors = validate(project, "Region", ["region"])
    assert [path for path, _ in errors] == ["properties.outputFieldName"]


def test_duplicate_group_field_is_rejected(project):
    errors = validate(project, "avg_price", ["city", "city"])
    assert [path for path, _ in errors] == ["properties.groupByColumnNames"]
    assert "'city'" in errors[0][1]


def test_output_name_clash_is_reported_before_the_schema_is_loaded(project):
    errors = validate(project, "region", ["region"], schema="")
    assert ("properties.outputFieldName" in [path for path, _ in errors])


def test_valid_configuration_has_no_diagnostics(project):
    assert validate(project, "avg_price", ["city"]) == []
