"""TextToColumns validate: missing noOfColumns, clashing output names, diagnostic paths."""
import sys
from pathlib import Path

from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "gems"))
from TextToColumns import TextToColumns  # noqa: E402

GEM = TextToColumns()
Props = TextToColumns.TextToColumnsProperties
SCHEMA = {"fields": [{"name": n, "dataType": {"type": "string"}}
                     for n in ["id", "full_name", "root_1_generated", "Token"]]}


def validate(props, schema=SCHEMA):
    component = Component(
        id="c1", component="TextToColumns", metadata=SqlNodeMetadata(label="TTC"),
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=schema)],
                        outputs=[NodePort(id="out0", slug="out0")]),
        properties=props)
    context = SqlContext(
        graph=SqlGraph(connections=[NodeConnection(id="k", source="n0", sourcePort="out0",
                                                   target="c1", targetPort="in0")],
                       nodes={"n0": SqlNodeMetadata(label="src")}),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return [(d.path, d.severity.name, d.message) for d in GEM.validate(context, component)
            if d.path.startswith("properties.") or d.path.startswith("component.properties.")]


def split_columns(**overrides):
    base = dict(columnNames="full_name", delimiter=",", split_strategy="splitColumns", noOfColumns=2)
    return Props(**{**base, **overrides})


def split_rows(**overrides):
    base = dict(columnNames="full_name", delimiter=",", split_strategy="splitRows")
    return Props(**{**base, **overrides})


def test_missing_number_of_columns_is_one_error_not_a_crash():
    result = validate(split_columns(noOfColumns=None))
    assert [(p, s) for p, s, _ in result] == [("properties.noOfColumns", "Error")]
    assert result[0][2] == "No of columns should be more than or equals to 1"


def test_generated_column_clashing_with_input_warns():
    result = validate(split_columns())
    assert len(result) == 1
    path, severity, message = result[0]
    assert (path, severity) == ("properties.splitColumnPrefix", "Warning")
    assert "root_1_generated" in message and "root_2_generated" not in message


def test_clash_is_case_insensitive():
    result = validate(split_columns(splitColumnPrefix="ROOT"))
    assert [(p, s) for p, s, _ in result] == [("properties.splitColumnPrefix", "Warning")]


def test_no_clash_no_warning():
    assert validate(split_columns(splitColumnPrefix="part")) == []


def test_no_clash_check_without_schema():
    result = validate(split_columns(), schema=None)
    assert [p for p, _, _ in result] == ["properties.columnNames"]


def test_split_rows_name_equal_to_another_input_column_warns():
    result = validate(split_rows(splitRowsColumnName="id"))
    assert [(p, s) for p, s, _ in result] == [("properties.splitRowsColumnName", "Warning")]
    assert "id" in result[0][2]


def test_split_rows_name_equal_to_the_split_column_is_not_flagged():
    assert validate(split_rows(splitRowsColumnName="full_name")) == []


def test_split_rows_new_name_is_not_flagged():
    assert validate(split_rows(splitRowsColumnName="piece")) == []


def test_column_missing_from_schema_uses_properties_path():
    result = validate(split_columns(columnNames="nope", splitColumnPrefix="part"))
    assert [(p, s) for p, s, _ in result] == [("properties.columnNames", "Error")]


def test_empty_schema_uses_properties_path():
    for schema in (None, ""):
        result = validate(split_columns(splitColumnPrefix="part"), schema=schema)
        assert [(p, s) for p, s, _ in result] == [("properties.columnNames", "Warning")]
