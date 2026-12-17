"""FindDuplicates: onChange and updateInputPortSlug refresh the component the same way."""
import contextlib
import io
import json

import code_to_visual_runner as c2v

CODE = ("{{ prophecy_basics.FindDuplicates(['src'], ['name'], '', 'duplicate', '', '', '', "
        "'selectedCols', ['id', 'name'], []) }}")
FIELDS = c2v.port_fields([{"name": "id", "dataType": "integer"}, {"name": "name", "dataType": "string"}])


def component_and_context(props):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    schema = json.dumps({"fields": FIELDS})
    component = Component(
        id="c1", component="FindDuplicates", metadata=SqlNodeMetadata(label="FindDuplicates"),
        ports=NodePorts(inputs=[NodePort(id="in0", slug="in0", schema=schema)],
                        outputs=[NodePort(id="out0", slug="out0", schema="")]),
        properties=props)
    context = SqlContext(
        graph=SqlGraph(connections=[NodeConnection(id="k", source="n0", sourcePort="out0",
                                                   target="c1", targetPort="in0")],
                       nodes={"n0": SqlNodeMetadata(label="src")}),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})
    return component, context


def test_both_refreshes_give_the_same_schema_and_relation(reopen):
    gem, props = reopen(CODE)
    component, context = component_and_context(props)
    with contextlib.redirect_stdout(io.StringIO()):
        by_on_change = gem.onChange(context, component, component)
        by_slug_update = gem.updateInputPortSlug(component, context)
    assert by_on_change.properties.schema == by_slug_update.properties.schema
    assert by_on_change.ports == by_slug_update.ports
    assert by_on_change.properties.relation_name == by_slug_update.properties.relation_name == ["src"]
    assert json.loads(by_on_change.properties.schema) == [
        {"name": "id", "dataType": "integer"}, {"name": "name", "dataType": "string"}]
