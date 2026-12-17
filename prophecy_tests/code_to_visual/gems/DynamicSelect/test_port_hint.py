import dataclasses

import pytest

import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([{"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"}])


@pytest.fixture
def gem(project):
    return project.gems[("prophecy_basics", "DynamicSelect")].instance


def component_and_context(gem, **flags):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    props = dataclasses.replace(gem.__class__.DynamicSelectProperties(), **flags)
    ports = NodePorts(
        inputs=[NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))],
        outputs=[NodePort(id="out0", slug="out0")],
    )
    component = Component(id="c1", component="DynamicSelect", metadata=SqlNodeMetadata(label="DynamicSelect"),
                          ports=ports, properties=props)
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return component, context


def hint(gem, **flags):
    component, context = component_and_context(gem, **flags)
    return gem.onChange(context, component, component).ports.outputs[0].description


def test_ticked_types_are_listed(gem):
    assert hint(gem, selectUsing="SELECT_FIELD_TYPES", strTypeChecked=True, intTypeChecked=True) == \
        "Columns of type String, Integer"


def test_no_types_ticked_uses_generic_text(gem):
    assert hint(gem, selectUsing="SELECT_FIELD_TYPES") == "Columns chosen by type"


def test_expression_mode(gem):
    assert hint(gem, selectUsing="SELECT_EXPR", customExpression="column_name like '%id%'") == \
        "Columns chosen by an expression"


@pytest.mark.parametrize("target_types", ["", "not json", "{}"])
def test_unreadable_target_types_use_generic_text(gem, target_types):
    component, _ = component_and_context(gem, targetTypes=target_types)
    assert gem._with_port_hints(component).ports.outputs[0].description == "Columns chosen by type"


@pytest.mark.parametrize("flags", [
    {"strTypeChecked": True, "intTypeChecked": True},
    {"boolTypeChecked": True, "structTypeChecked": True, "dateTypeChecked": True},
    {"selectUsing": "SELECT_EXPR", "customExpression": "x"},
    {},
])
def test_update_input_port_slug_matches_on_change(gem, flags):
    component, context = component_and_context(gem, **flags)
    assert gem.updateInputPortSlug(component, context) == gem.onChange(context, component, component)


def test_target_types_keep_the_checkbox_order_and_the_schema_is_copied(gem):
    all_types = {flag: True for flag in [
        "boolTypeChecked", "strTypeChecked", "intTypeChecked", "shortTypeChecked", "byteTypeChecked",
        "longTypeChecked", "floatTypeChecked", "doubleTypeChecked", "decimalTypeChecked", "binaryTypeChecked",
        "dateTypeChecked", "timestampTypeChecked", "structTypeChecked",
    ]}
    component, context = component_and_context(gem, **all_types)
    props = gem.onChange(context, component, component).properties
    assert c2v.json.loads(props.targetTypes) == [
        "Boolean", "String", "Integer", "Short", "Byte", "Long", "Float", "Double",
        "Decimal", "Binary", "Date", "Timestamp", "Struct",
    ]
    assert c2v.json.loads(props.schema) == [
        {"name": "id", "dataType": "Integer"}, {"name": "name", "dataType": "String"},
    ]


def test_empty_input_schema_is_still_an_error(gem):
    component, context = component_and_context(gem)
    component = component.bindPorts(dataclasses.replace(
        component.ports, inputs=[dataclasses.replace(component.ports.inputs[0], schema="")]))
    with pytest.raises(ValueError, match="input schema is empty"):
        gem.onChange(context, component, component)
