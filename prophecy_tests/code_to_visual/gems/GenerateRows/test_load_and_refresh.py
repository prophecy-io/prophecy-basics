"""GenerateRows: code with missing arguments still loads, and an input whose schema is not known yet does not crash the editor."""
from dataclasses import replace

import pytest

FULL_CODE = ("{{ prophecy_basics.GenerateRows(['src'],'[{\"name\": \"id\"}]',\"1\",\"value <= 10\",\"value + 1\","
             "'value','50','recursive') }}")
NO_FORCE_MODE = ("{{ prophecy_basics.GenerateRows(['src'],'[{\"name\": \"id\"}]',\"1\",\"value <= 10\",\"value + 1\","
                 "'value','50') }}")
NO_MAX_ROWS_OR_FORCE_MODE = ("{{ prophecy_basics.GenerateRows(['src'],'[{\"name\": \"id\"}]',\"1\",\"value <= 10\","
                             "\"value + 1\",'value') }}")


@pytest.fixture
def component():
    from prophecy.cb.sql.Component import Component, NodePorts, NodePort, SqlNodeMetadata

    def build(props, input_schema):
        return Component(id="c1", component="GenerateRows", metadata=SqlNodeMetadata(label="GenerateRows"),
                         ports=NodePorts(inputs=[NodePort(id="in0", slug="src", schema=input_schema)], outputs=[]),
                         properties=props)

    return build


@pytest.fixture
def context():
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph
    return SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                      projectMacros=[], dependencyProjectMacros={})


def test_code_missing_force_mode_loads_with_recursive(reopen):
    _, props = reopen(NO_FORCE_MODE)
    assert (props.column_name, props.max_rows, props.force_mode) == ("value", "50", "recursive")


def test_code_missing_max_rows_and_force_mode_loads_with_100_rows(reopen):
    _, props = reopen(NO_MAX_ROWS_OR_FORCE_MODE)
    assert (props.column_name, props.max_rows, props.force_mode) == ("value", "100", "recursive")


def test_code_from_apply_loads_back_to_the_same_properties(reopen):
    gem, props = reopen(FULL_CODE)
    assert (props.column_name, props.max_rows, props.force_mode) == ("value", "50", "recursive")
    assert gem.apply(props) == FULL_CODE
    assert reopen(gem.apply(props))[1] == props


def test_apply_without_column_name_writes_an_empty_name(reopen):
    gem, props = reopen(FULL_CODE)
    code = gem.apply(replace(props, column_name=None))
    assert "'None'" not in code
    assert code.split(",")[-3] == "''"


@pytest.mark.parametrize("unknown_schema", [None, ""])
def test_input_with_unknown_schema_keeps_the_properties(reopen, component, context, unknown_schema):
    gem, props = reopen(FULL_CODE)
    comp = component(props, unknown_schema)

    assert gem.onChange(context, comp, comp).properties == props
    assert gem.updateInputPortSlug(comp, context).properties == props


@pytest.mark.parametrize("unknown_schema", [None, ""])
def test_validate_warns_that_the_input_schema_is_unknown(reopen, component, context, unknown_schema):
    from prophecy.cb.sql.MacroBuilderBase import SeverityLevelEnum
    gem, props = reopen(FULL_CODE)
    diagnostics = gem.validate(context, component(props, unknown_schema))
    warnings = [d for d in diagnostics if d.severity == SeverityLevelEnum.Warning]
    assert [(d.path, d.message) for d in warnings] == [(
        "component.ports.inputs",
        "Input schema is empty. Run or connect the upstream step so its columns are known.")]


def test_on_change_and_update_input_port_slug_refresh_the_properties_the_same_way(reopen, component, context):
    gem, props = reopen(FULL_CODE)
    comp = component(props, '{"fields": [{"name": "id", "dataType": {"type": "integer"}}]}')

    refreshed = gem.onChange(context, comp, comp)

    assert refreshed.properties.schema == '[{"name": "id", "dataType": "integer"}]'
    assert refreshed.properties.relation_name == ["src"]
    assert gem.updateInputPortSlug(comp, context).properties == refreshed.properties
