"""JSONParse validation: missing or odd input schemas, and an output column that already exists."""
import json
from dataclasses import replace

import pytest

SAMPLE = '{"a": 1}'
EMPTY_SCHEMA = "Input schema is empty."


def fields(*names):
    return {"fields": [{"name": n, "type": "string", "nullable": True, "metadata": {}} for n in names]}


@pytest.fixture
def validate(reopen, monkeypatch):
    from prophecy.cb.sql.MacroBuilderBase import MacroSpec
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    monkeypatch.setattr(MacroSpec, "validate", lambda self, context, component: [])
    gem, base = reopen("{{ prophecy_basics.JSONParse(['src'], 'json_col', 'parseFromSampleRecord', '', '') }}")
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})

    def run(schema="missing_port", **props):
        inputs = [] if schema == "missing_port" else [NodePort(id="in0", slug="in0", schema=schema)]
        component = Component(id="c1", component="JSONParse", metadata=SqlNodeMetadata(label="JSONParse"),
                              ports=NodePorts(inputs=inputs, outputs=[]), properties=replace(base, **props))
        return [(d.path, d.message, d.severity.name) for d in gem.validate(context, component)]

    return run


def messages(diagnostics, path):
    return [m for p, m, _ in diagnostics if p == path]


def test_no_input_port_gives_the_empty_schema_warning(validate):
    assert messages(validate(columnName="json_col"), "component.properties.columnName") == [EMPTY_SCHEMA]


def test_schema_without_fields_gives_the_empty_schema_warning(validate):
    assert messages(validate({}, columnName="json_col"), "component.properties.columnName") == [EMPTY_SCHEMA]


def test_vertical_without_input_port_or_schema_gives_the_empty_schema_warning(validate):
    kw = dict(flatten_method="vertical_flatten", verticalColumnName="json_col")
    for schema in ("missing_port", None, "", {}):
        assert messages(validate(schema, **kw), "component.properties.verticalColumnName") == [EMPTY_SCHEMA]


def test_vertical_accepts_a_json_string_schema(validate):
    kw = dict(flatten_method="vertical_flatten", verticalColumnName="json_col")
    assert validate(json.dumps(fields("json_col")), **kw) == []
    assert messages(validate(json.dumps(fields("other")), **kw), "component.properties.verticalColumnName") == [
        "Selected column json_col is not present in input schema."]


def test_vertical_unparseable_string_schema_gives_the_empty_schema_warning(validate):
    kw = dict(flatten_method="vertical_flatten", verticalColumnName="json_col")
    assert messages(validate("not json", **kw), "component.properties.verticalColumnName") == [EMPTY_SCHEMA]


def test_existing_parsed_column_warns_when_the_gem_adds_it(validate):
    result = validate(fields("json_col", "json_col_parsed"), columnName="json_col", sampleRecord=SAMPLE)
    assert [(p, s) for p, _, s in result] == [("component.properties.columnName", "Warning")]
    assert "json_col_parsed" in result[0][1]


def test_existing_parsed_column_warns_for_a_schema_with_a_struct(validate):
    result = validate(fields("json_col", "json_col_parsed"), columnName="json_col",
                      parsingMethod="parseFromSchema", sampleSchema="STRUCT<a: INT>")
    assert [s for _, _, s in result] == ["Warning"]


def test_no_collision_warning_when_the_column_is_passed_through(validate):
    assert validate(fields("json_col", "json_col_parsed"), columnName="json_col", sampleRecord="") == []


def test_no_collision_warning_without_an_existing_parsed_column(validate):
    assert validate(fields("json_col"), columnName="json_col", sampleRecord=SAMPLE) == []
