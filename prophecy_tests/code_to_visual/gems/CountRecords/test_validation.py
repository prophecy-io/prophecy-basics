"""CountRecords: validate() reports missing columns and a missing input name in plain words."""
from dataclasses import replace

import pytest

import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["customer_id", "name"]])
COLUMNS = "component.properties.column_names"
RELATION = "component.properties.relation_name"


def errors(project, path, relations=("src",), schema=None, **props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "CountRecords")]
    after = c2v.run_onchange(gem, gem.instance.CountRecordsProperties(**props),
                             FIELDS, list(relations))
    if schema is not None:
        after = replace(after, schema=schema)
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="CountRecords", metadata=SqlNodeMetadata(label="CountRecords"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=after)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return [d.message for d in gem.instance.validate(context, component) if d.path == path]


@pytest.mark.parametrize("method", ["count_non_null_records", "count_distinct_records"])
def test_no_columns_is_an_error(project, method):
    assert errors(project, COLUMNS, count_method=method) == ["Select at least one column to count."]


@pytest.mark.parametrize("method", ["count_non_null_records", "count_distinct_records"])
def test_missing_column_is_an_error(project, method):
    assert errors(project, COLUMNS, count_method=method, column_names=["id", "name"]) == [
        "These columns are not in the input: id. Remove them or reconnect the input."]


@pytest.mark.parametrize("method", ["count_non_null_records", "count_distinct_records"])
def test_existing_columns_are_fine(project, method):
    assert errors(project, COLUMNS, count_method=method, column_names=["customer_id", "name"]) == []


def test_count_all_ignores_leftover_columns(project):
    assert errors(project, COLUMNS, count_method="count_all_records", column_names=["gone"]) == []


def test_empty_relation_name_is_an_error(project):
    assert errors(project, RELATION, relations=[""], count_method="count_all_records") == [
        "Connect an input to this gem: the input has no name to count from."]


def test_named_input_has_no_relation_error(project):
    assert errors(project, RELATION, count_method="count_all_records") == []


def test_unreadable_saved_schema_skips_the_column_check(project):
    assert errors(project, COLUMNS, count_method="count_non_null_records", column_names=["x"], schema="None") == []
