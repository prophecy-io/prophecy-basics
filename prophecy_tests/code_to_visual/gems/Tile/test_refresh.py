import code_to_visual_runner as c2v

FIELDS = c2v.port_fields([{"name": n, "dataType": "Integer"} for n in ["id", "amount"]])


def build(project):
    from prophecy.cb.sql.Component import Component, NodePort, NodePorts, SqlNodeMetadata
    from prophecy.cb.sql.SqlContext import SqlContext, SqlGraph

    gem = project.gems[("prophecy_basics", "Tile")]
    port = NodePort(id="in0", slug="in0", schema=c2v.json.dumps({"fields": FIELDS}))
    component = Component(id="c1", component="Tile", metadata=SqlNodeMetadata(label="Tile"),
                          ports=NodePorts(inputs=[port], outputs=[]),
                          properties=gem.instance.TileProperties())
    context = SqlContext(graph=SqlGraph(connections=[], nodes={}), projectName="prophecy_basics",
                         projectMacros=[], dependencyProjectMacros={})
    return gem.instance, component, context


def test_on_change_and_update_input_port_slug_agree(project):
    gem, component, context = build(project)
    changed = gem.onChange(context, component, component)
    refreshed = gem.updateInputPortSlug(component, context)
    assert changed.properties.schema == refreshed.properties.schema
    assert changed.properties.relation_name == refreshed.properties.relation_name
    assert c2v.json.loads(changed.properties.schema) == [
        {"name": "id", "dataType": "Integer"}, {"name": "amount", "dataType": "Integer"}]
