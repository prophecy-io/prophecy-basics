"""DataCleansing: onChange and updateInputPortSlug refresh the schema and relation the same way."""
import code_to_visual_runner as c2v

CODE = "{{ prophecy_basics.DataCleansing(['src'], [], 'keepOriginal', ['name']) }}"
FIELDS = c2v.port_fields([{"name": "name", "dataType": "String"}, {"name": "age", "dataType": "Integer"}])


def test_both_hooks_give_the_same_result(project, reopen):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import NodeConnection, SqlContext, SqlGraph

    gem, props = reopen(CODE)
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="DataCleansing", metadata=SqlNodeMetadata(label="DataCleansing"),
                          ports=NodePorts(inputs=[port], outputs=[]), properties=props)
    context = SqlContext(
        graph=SqlGraph(connections=[NodeConnection(id="conn0", source="node0", sourcePort="out0",
                                                   target="c1", targetPort="in0")],
                       nodes={"node0": SqlNodeMetadata(label="src")}),
        projectName="prophecy_basics", projectMacros=[], dependencyProjectMacros={})

    from_on_change = gem.onChange(context, component, component).properties
    from_slug_update = gem.updateInputPortSlug(component, context).properties

    assert from_on_change == from_slug_update
    assert from_on_change.schema == '[{"name": "name", "dataType": "String"}, {"name": "age", "dataType": "Integer"}]'
    assert from_on_change.relation_name == ["src"]
