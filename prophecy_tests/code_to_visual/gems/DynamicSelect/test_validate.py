from dataclasses import replace

import pytest

RULE_BOX = "component.properties.customExpression"


@pytest.fixture
def check(project):
    from prophecy.cb.sql.Component import Component, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "DynamicSelect")]
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName=gem.project_name,
                         projectMacros=[], dependencyProjectMacros={})

    def _check(**changes):
        props = replace(gem.properties_cls(relation_name=["source"]), **changes)
        component = Component(id="c1", component=gem.gem_name, metadata=SqlNodeMetadata(label="c1"),
                              ports=NodePorts(inputs=[], outputs=[]), properties=props)
        return [(d.path, d.message) for d in gem.instance.validate(context, component)
                if "doesn't exist" not in d.message]

    return _check


@pytest.mark.parametrize("rule", ["", "   ", "\n\t "])
def test_blank_rule_is_an_error_on_the_rule_box(check, rule):
    assert [path for path, _ in check(selectUsing="SELECT_EXPR", customExpression=rule)] == [RULE_BOX]


def test_normal_rule_is_accepted(check):
    assert check(selectUsing="SELECT_EXPR", customExpression="column_type == 'string'") == []


def test_no_type_ticked_is_still_an_error_on_select_using(check):
    assert [path for path, _ in check(selectUsing="SELECT_FIELD_TYPES")] == ["component.properties.selectUsing"]


def test_ticked_type_is_accepted(check):
    assert check(selectUsing="SELECT_FIELD_TYPES", strTypeChecked=True) == []


@pytest.mark.parametrize("relation_name", [[""], ["  "]])
def test_disconnected_input_is_an_error(check, relation_name):
    errors = check(selectUsing="SELECT_FIELD_TYPES", strTypeChecked=True, relation_name=relation_name)
    assert [message for _, message in errors] == ["Connect an input to DynamicSelect"]


def test_connected_input_has_no_error(check):
    assert check(selectUsing="SELECT_FIELD_TYPES", strTypeChecked=True, relation_name=["orders"]) == []
