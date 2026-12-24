"""XMLParse validation: missing or odd input schemas, an output column that already exists, non-text columns."""
import json
from dataclasses import replace

import pytest

SAMPLE = "<root><a>1</a></root>"
EMPTY_SCHEMA = "Input schema is empty."
COLUMN = "component.properties.columnName"


def fields(*names, **types):
    return {"fields": [{"name": n, "type": types.get(n, "string"), "nullable": True, "metadata": {}} for n in names]}


@pytest.fixture
def validate(reopen, monkeypatch):
    from prophecy.cb.sql.MacroBuilderBase import MacroSpec
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    monkeypatch.setattr(MacroSpec, "validate", lambda self, context, component: [])
    gem, base = reopen("{{ prophecy_basics.XMLParse(['src'], 'xml_col', 'parseFromSampleRecord', '', '') }}")
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})

    def run(schema="missing_port", **props):
        inputs = [] if schema == "missing_port" else [NodePort(id="in0", slug="in0", schema=schema)]
        component = Component(id="c1", component="XMLParse", metadata=SqlNodeMetadata(label="XMLParse"),
                              ports=NodePorts(inputs=inputs, outputs=[]), properties=replace(base, **props))
        return [(d.path, d.message, d.severity.name) for d in gem.validate(context, component)]

    return run


def messages(diagnostics, path=COLUMN):
    return [m for p, m, _ in diagnostics if p == path]


@pytest.mark.parametrize("schema", ["missing_port", None, "", {}, "not json", "[]", {"fields": None}, {"fields": "x"}])
def test_missing_or_unusable_input_schema_gives_the_empty_schema_warning(validate, schema):
    result = validate(schema, columnName="xml_col")
    assert [(p, m, s) for p, m, s in result] == [(COLUMN, EMPTY_SCHEMA, "Warning")]


def test_accepts_a_json_string_schema(validate):
    assert validate(json.dumps(fields("xml_col")), columnName="xml_col") == []
    assert messages(validate(json.dumps(fields("other")), columnName="xml_col")) == [
        "Selected column xml_col is not present in input schema."]


def test_missing_column_is_an_error(validate):
    result = validate(fields("other"), columnName="xml_col")
    assert result == [(COLUMN, "Selected column xml_col is not present in input schema.", "Error")]


def test_existing_parsed_column_warns_when_the_gem_adds_it_from_a_sample(validate):
    result = validate(fields("xml_col", "xml_col_parsed"), columnName="xml_col", sampleRecord=SAMPLE)
    assert [(p, s) for p, _, s in result] == [(COLUMN, "Warning")]
    assert result[0][1] == ("The input already has a column named xml_col_parsed, so the output will have two "
                            "columns with that name. Rename or drop it before this step.")


def test_existing_parsed_column_warns_when_the_gem_adds_it_from_a_schema(validate):
    result = validate(fields("xml_col", "xml_col_parsed"), columnName="xml_col",
                      parsingMethod="parseFromSchema", sampleSchema="STRUCT<a: INT>")
    assert [s for _, _, s in result] == ["Warning"]


def test_no_collision_warning_when_the_column_is_passed_through(validate):
    assert validate(fields("xml_col", "xml_col_parsed"), columnName="xml_col", sampleRecord="") == []


def test_no_collision_warning_without_an_existing_parsed_column(validate):
    assert validate(fields("xml_col"), columnName="xml_col", sampleRecord=SAMPLE) == []


@pytest.mark.parametrize("type_name", ["integer", "long", "double", "date", "timestamp", "boolean", "Integer", "NUMBER(38,0)", "TIMESTAMP_NTZ", "decimal(10,2)"])
def test_non_text_column_warns(validate, type_name):
    result = validate(fields("xml_col", xml_col=type_name), columnName="xml_col", sampleRecord=SAMPLE)
    assert result == [(COLUMN, "Column xml_col is not a text column; XML can only be parsed from text.", "Warning")]


def test_non_text_column_is_read_from_a_data_type_key(validate):
    schema = {"fields": [{"name": "xml_col", "dataType": {"type": "Integer"}}]}
    assert messages(validate(schema, columnName="xml_col", sampleRecord=SAMPLE)) == [
        "Column xml_col is not a text column; XML can only be parsed from text."]


@pytest.mark.parametrize("type_name", ["string", "String", "varchar(20)", "char(3)", "TEXT", "VARIANT", "some_unknown_type", {"type": "struct"}, None])
def test_text_or_unknown_type_column_has_no_warning(validate, type_name):
    assert validate(fields("xml_col", xml_col=type_name), columnName="xml_col", sampleRecord=SAMPLE) == []


def test_non_text_column_is_read_from_a_flat_data_type(validate):
    schema = {"fields": [{"name": "xml_col", "dataType": "Integer"}]}
    assert messages(validate(schema, columnName="xml_col", sampleRecord=SAMPLE)) == [
        "Column xml_col is not a text column; XML can only be parsed from text."]
