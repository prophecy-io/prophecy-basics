"""Imputation: onChange and updateInputPortSlug refresh schema and relation_name from the input port."""
import json

import pytest

import code_to_visual_runner as c2v

CODE = ("{{ prophecy_basics.Imputation(['src'], [{'name': 'age', 'dataType': 'Integer'}], ['age'], "
        "'user', '-1', 'mode', '', true, true) }}")
FIELDS = c2v.port_fields([{"name": "age", "dataType": "Integer"}, {"name": "city", "dataType": "String"}])
USER_PROPS = ("columnNames", "replaceIncomingType", "incomingUserValue", "replaceWithType",
              "replaceWithUserValue", "includeImputedIndicator", "outputImputedAsSeparateField")


def build(props, slug="in0"):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    port = NodePort(id="in0", slug=slug, schema=json.dumps({"fields": FIELDS}))
    out = NodePort(id="out0", slug="out")
    component = Component(id="c1", component="Imputation", metadata=SqlNodeMetadata(label="Imputation"),
                          ports=NodePorts(inputs=[port], outputs=[out]), properties=props)
    context = SqlContext(
        graph=SqlGraph(
            connections=[NodeConnection(id="k", source="n0", sourcePort="out0", target="c1", targetPort="in0")],
            nodes={"n0": SqlNodeMetadata(label="orders")}),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return component, context


@pytest.mark.parametrize("slug, relation", [("in0", ["orders"]), ("raw", ["raw"])])
@pytest.mark.parametrize("refresh", ["onChange", "updateInputPortSlug"])
def test_schema_and_relation_come_from_the_input_port(reopen, refresh, slug, relation):
    gem, props = reopen(CODE)
    component, context = build(props, slug)
    result = (gem.onChange(context, component, component) if refresh == "onChange"
              else gem.updateInputPortSlug(component, context))
    after = result.properties
    assert json.loads(after.schema) == [{"name": "age", "dataType": "Integer"},
                                        {"name": "city", "dataType": "String"}]
    assert after.relation_name == relation
    for name in USER_PROPS:
        assert getattr(after, name) == getattr(props, name)
    [out] = result.ports.outputs
    if hasattr(out, "incomingAliases"):
        assert out.incomingAliases == relation
        assert out.description == "Values -1 in age replaced with the mode"
