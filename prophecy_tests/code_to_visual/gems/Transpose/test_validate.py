"""Transpose.validate: output column names must be non-blank and must not clash."""
import code_to_visual_runner as c2v
from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

COLUMNS = ["id", "region", "name", "value", "q1", "q2"]


def validate(project, **props):
    gem = project.gems[("prophecy_basics", "Transpose")]
    fields = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in COLUMNS])
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": fields}))
    properties = gem.properties_cls(relation_name=["src"], dataColumns=["q1", "q2"], **props)
    component = Component(id="c1", component="Transpose", metadata=SqlNodeMetadata(label="Transpose"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=properties)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [(d.path, d.message) for d in gem.instance.validate(context, component) if d.path]


def test_valid_config_has_no_errors(project):
    assert validate(project, keyColumns=["id"], customNames=True, nameColumn="quarter", valueColumn="amount") == []


def test_name_column_same_as_key_column_is_an_error_on_name_column(project):
    errors = validate(project, keyColumns=["region"], customNames=True, nameColumn="region", valueColumn="amount")
    assert [path for path, _ in errors] == ["properties.nameColumn"]
    assert "'region'" in errors[0][1] and "key column" in errors[0][1]


def test_value_column_same_as_key_column_ignores_case(project):
    errors = validate(project, keyColumns=["Region"], customNames=True, nameColumn="quarter", valueColumn="region")
    assert [path for path, _ in errors] == ["properties.valueColumn"]


def test_name_column_same_as_value_column_is_an_error_on_value_column(project):
    errors = validate(project, keyColumns=["id"], customNames=True, nameColumn="x", valueColumn="X")
    assert [path for path, _ in errors] == ["properties.valueColumn"]
    assert "'X'" in errors[0][1] or "'x'" in errors[0][1]


def test_default_name_clashes_with_key_column_named_name(project):
    errors = validate(project, keyColumns=["name"], customNames=False)
    assert [path for path, _ in errors] == ["properties.nameColumn"]


def test_whitespace_only_name_is_empty_and_not_also_a_collision(project):
    errors = validate(project, keyColumns=["id"], customNames=True, nameColumn="   ", valueColumn="amount")
    assert errors == [("properties.nameColumn", "Name column can't be empty.")]


def test_whitespace_only_value_is_empty_and_not_also_a_collision(project):
    errors = validate(project, keyColumns=["id"], customNames=True, nameColumn="quarter", valueColumn="  ")
    assert errors == [("properties.valueColumn", "Value column can't be empty.")]


def test_clash_is_reported_even_when_custom_names_is_off(project):
    errors = validate(project, keyColumns=["region"], customNames=False, nameColumn="region", valueColumn="amount")
    assert [path for path, _ in errors] == ["properties.nameColumn"]
